#!/usr/bin/env python3
"""
One US upland crop estimate, refined month by month (July -> January).

Each month starts from the previous month's estimate and folds in the evidence that has arrived,
in order of how hard it is:
  weather   - county drought intensity over West Texas cotton counties (Jun -> Aug), West Texas Palmer index
  ratings   - crop condition (Texas)
  acreage   - Texas abandonment (logit): drought prior (Texas cotton-area D2-D4 intensity, May -> date), adjusted by the
              FSA failed share against the same release date in nearby seasons; production per planted acre from
              Texas share x abandonment and Texas condition, from July
  classing  - upland bales classed so far by region (classing offices) / share that region normally has
              classed at this point of its harvest, from October
  ginnings  - NASS upland bales ginned by state / share normally ginned at this stage of harvest (harvest-lag
              method of model.gin_pace), with a crop-size term from December (big crops gin slower), from October
All in log production. Each update weights the new evidence against the running estimate by their
out-of-sample errors at that month in past seasons, allowing for the two being correlated
(w = (Vp - C) / (Vp + Ve - 2C)). The 95% range at each month is the out-of-sample error of the final
estimate at that month. Seasons are left out one at a time.

Outputs: data/refined/refined.json (outputs only, merged into docs/data/crop.json by build.py).
Diagnostics (backtest, weights, evidence readings): .cache/refined/diagnostics.json (not committed).
Target: NASS final US upland production (it matches the March WASDE upland figure closely, so it is kept).
Run from the repo root:  python scripts/refined.py
"""
import json, math, os, sys
from datetime import date
from functools import lru_cache
import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import load                                     # noqa: E402
import model                                    # noqa: E402

OUT = os.path.join(load.D, "refined", "refined.json")
CACHE = os.path.join(load.ROOT, ".cache", "refined")
WASDE_URL = "https://raw.githubusercontent.com/BMR-Com/wasde-analytics/main/data/Cotton.json"
# model switches (each kept only if it lowered leave-one-season-out errors; REFINED_CFG overrides for tests)
CFG = {"start": 7,            # first month of the chain (July; May/June added noise, not information)
       "fsa": "ratio",        # FSA Texas failed share projected to the season's final release: raw | ratio | nass
       "fsa_near": 6,         # ...from the 6 nearest seasons (failed acres have been reported later since 2023)
       "extreme": None,       # Palmer hinge / "quad" (tested, not kept: depends on 2-3 dry seasons)
       "cls": "region",       # classing pace by region (West Texas / South Texas / rest from classing offices): us | region
       "size": 1.0,           # crop-size term in the ginning pace (big crops gin slower), from December: 0 = off
       "size_dec": True,
       "size_cls": False,
       "late": None,          # planting / boll-opening delay shift of the calendar pace (tested, not kept)
       "band": "sym",         # sym | semi (tested, not kept: coverage fell below 95%)
       "drought": "wtx_i2s",  # county USDM intensity (D2 + 2xD3 + 3xD4), West Texas cotton counties, June-August
       "acreage": "aband",    # acreage step: Texas abandonment (logit, drought prior adjusted by FSA vs same date) -> production
       "aband_spec": "d",     # abandonment drivers: Texas cotton-area drought intensity May -> date
       "aband_fsa": True,
       "aband_reg": "ci",     # production per planted acre ~ Texas share x abandonment + Texas condition
       "aband_from": 7,
       "aband_report": "dpc",  # abandonment shown in diagnostics: drought + Palmer + Texas condition (+ FSA)
       "gin_cov": None,       # Texas gin-pace covariate: wtx_rain | gins_cap | gins_chg (tested, not kept)
       "gin_fin": False,      # finished-ginning rule: False | True (increment <= 3%) | "peak" (pace < gin_peak of season peak); tested, not kept
       "gin_peak": 0.25,
       "gin_fix": True,       # archive seasons (2007-2015): last-report finals scaled up to the May-final ratio
       "gin_region": True,    # ginnings paced and converted by ginning region (cross-border ginning nets out)
       "gin_kconv": None,     # state pace with region conversion (tested, not kept)
       "gin_ksize": False,    # size-dependent production / running-bale ratio, Texas / Southwest (tested, not kept)
       "gin_post": "calendar",  # December on (crop progress has ended): ginning pace by calendar date only, no harvest matching
       "gin_avg2": False,     # December on: average the last two reports (tested: Dec ginnings error 6.2% -> 7.3%, 2013-25; not kept)
       "cls_post": "calendar",  # December on: classing pace by calendar date too (harvest curve is only an extrapolation)
       "gin_tx_office": True}   # December on: Southwest ginnings split West / South Texas by classing office, each region paced by its own calendar      # December on: average the ginnings reading of the last two reports (one weather-hit report does not swing it)
CFG.update(json.loads(os.environ.get("REFINED_CFG", "{}")))
ALL_MONTHS = [5, 6, 7, 8, 9, 10, 11, 12, 1]
MONTHS = [m for m in ALL_MONTHS if m >= CFG["start"] or m < 5]
MLAB = {5: "May", 6: "Jun", 7: "Jul", 8: "Aug", 9: "Sep", 10: "Oct", 11: "Nov", 12: "Dec", 1: "Jan"}
FIRST = 2010                                     # first season with USDA planted acres by report month
ROBUST = True                                    # winsorise errors when estimating weights (limits one-off seasons like 2017)
STEPS = [("drought", 5), ("palmer", 5), ("ratings", 6), ("acreage", 7), ("classing", 10), ("ginnings", 10), ("usda", 8)]
LABEL = {"drought": "Weather", "palmer": "Weather", "ratings": "Crop ratings", "acreage": "FSA acreage", "classing": "Classing", "ginnings": "Ginnings", "usda": "USDA"}
MIN_YEARS = 6


def asof(y, m, today=None):
    yy = y + 1 if m < 5 else y
    d = (pd.Timestamp(yy, m, 1) + pd.offsets.MonthEnd(0))
    if today is not None:
        d = min(d, today)
    return d


# ───────────────────────── inputs ─────────────────────────
def wasde():
    loc = os.environ.get("WASDE_LOCAL")
    if loc:
        d = json.load(open(loc))
    else:
        import requests
        d = requests.get(WASDE_URL, timeout=60).json()
    out = {}
    for k, v in d["data"].items():
        p = k.split("||")
        if len(p) != 3 or p[0] != "United States" or p[1] not in ("Planted", "Production"):
            continue
        y = int(p[2][:4])
        for r in v:
            fy, fm = int(r["forecastYear"]), int(r["forecastMonth"])
            if (fy, fm) < (y, 5) or r.get("value") is None:
                continue
            out[(p[1], y, fy, fm)] = float(r["value"])
    return out


def wasde_at(W, item, y, D):
    """Latest WASDE value for crop year y released by date D (report out ~12th)."""
    best, key = None, None
    for (it, yy, fy, fm), v in W.items():
        if it != item or yy != y:
            continue
        rel = pd.Timestamp(fy, fm, 12)
        if rel <= D and (key is None or (fy, fm) > key):
            best, key = v, (fy, fm)
    return best


def wasde_series(W, item, y):
    return sorted([(pd.Timestamp(fy, fm, 12), v) for (it, yy, fy, fm), v in W.items() if it == item and yy == y])


GIN_REGIONS = {"R_SW": ("TX", "OK", "NM", "KS"), "R_MSN": ("MO", "AR", "TN"), "R_SE": ("GA", "FL", "AL"),
               "R_DELTA": ("MS", "LA"), "R_CAR": ("NC", "SC", "VA"), "R_FW": ("AZ", "CA")}
REGION_HARVEST = {"R_SW": "TX", "R_MSN": "AR", "R_SE": "GA", "R_DELTA": "MS", "R_CAR": "NC", "R_FW": "CA"}


class Inputs:
    def __init__(self):
        self._cls_parts, self._gin_parts = {}, {}
        self.ann = load.annual()
        self.cond, self.prog = load.nass_weekly()
        self.cur = int(self.cond.year.max())
        a = pd.read_csv(os.path.join(load.D, "drought", "cotton_area_drought.csv"))
        a["week"] = pd.to_datetime(a.week)
        self.dr = a
        c = pd.read_csv(os.path.join(load.D, "westtx", "climdiv.csv"))
        c = c[(c.element == "pdsi") & (c.value > -9.9)]
        self.pdsi = c.groupby(["year", "month"]).value.mean()
        cp = pd.read_csv(os.path.join(load.D, "westtx", "climdiv.csv"))
        cp = cp[(cp.element == "pcpn") & (cp.value > -9.9)]
        self.pcpn = cp.groupby(["year", "month"]).value.mean()
        f = pd.read_csv(os.path.join(load.D, "fsa", "fsa_cotton_state.csv"))
        f = f[f.type.str.upper().str.contains("UPLAND") & ~f.type.str.upper().str.contains("SEED")].copy()
        f["rel"] = pd.to_datetime(f.release)
        f["st"] = f.state.str.upper().map(load.NAME_STATE)
        self.fsa = f
        self.W = wasde()
        self.prod = load.pick(self.ann, "upland_prod", final_only=True)
        self.planted = load.pick(self.ann, "upland_planted", final_only=True)
        self.all_prod = load.pick(self.ann, "all_prod", final_only=True)
        self.harv = load.pick(self.ann, "upland_harvested", final_only=True)
        self._classing()
        self._classing_regions()
        self._ginnings()
        self._delays()
        self._county_drought()
        self._gins()

    # target
    def final(self, y):
        return self.prod.get((y, "US")) if y < self.cur else None

    def tx_share(self, y):
        """Texas share of US upland planted area, previous season (known in May)."""
        t, u = self.planted.get((y - 1, "TX")), self.planted.get((y - 1, "US"))
        return t / u if t and u else 0.5

    # ── weather ──
    def weather(self, y, D):
        end = min(D - pd.Timedelta(days=2), pd.Timestamp(y, 10, 31))       # USDM map released Thursday
        w = self.dr[(self.dr.week >= pd.Timestamp(y, 3, 1)) & (self.dr.week <= end)]
        tx, us = w[w.location == "TX"].d2, w[w.location == "US"].d2
        # Palmer index, West Texas (High Plains + Low Rolling Plains), monthly, out ~10th of the next month
        ms = [(y, m) for m in range(3, 11) if pd.Timestamp(y, m, 1) + pd.offsets.MonthEnd(0) + pd.Timedelta(days=10) <= D]
        pv = [self.pdsi.get(k) for k in ms]
        pv = [v for v in pv if v is not None and np.isfinite(v)]
        if not pv:                                       # May: latest winter reading
            pv = [v for v in [self.pdsi.get((y, 3)), self.pdsi.get((y, 2)), self.pdsi.get((y, 1))] if v is not None and np.isfinite(v)][:1] \
                if pd.Timestamp(y, 3, 31) + pd.Timedelta(days=10) <= D else \
                [v for v in [self.pdsi.get((y, 2)), self.pdsi.get((y, 1))] if v is not None and np.isfinite(v)][:1]
        js = w[w.week.dt.month.isin([6, 7, 8])]
        txs = js[js.location == "TX"]
        out_s = {"txd2s": float(txs.d2.mean()) if len(txs) else np.nan,
                 "txi2s": float((txs.d2 + txs.d3).mean()) if len(txs) and "d3" in txs else np.nan}
        return {**out_s, "txd2": float(tx.mean()) if len(tx) else np.nan, "usd2": float(us.mean()) if len(us) else np.nan,
                "pdsi": float(np.mean(pv)) if pv else np.nan, "drought_to": w.week.max() if len(w) else None}

    # ── ratings ──
    def ratings(self, y, D):
        out = {}
        for s in ("TX", "US"):
            c = self.cond[(self.cond.year == y) & (self.cond.state == s) & (self.cond.week_ending + pd.Timedelta(days=1) <= D)]
            c = c.sort_values("week_ending").tail(2)
            out[s.lower() + "ci"] = float(c.ci.mean()) if len(c) else np.nan
            out[s.lower() + "pvp"] = float(c.pvp.mean()) if len(c) else np.nan
            if s == "US":
                out["ratings_to"] = c.week_ending.max() if len(c) else None
        return out

    # ── FSA ──
    def acreage(self, y, D, lP):
        f = self.fsa[(self.fsa.crop_year == y) & (self.fsa.rel <= D)]
        if not len(f):
            return {"fs_tx": np.nan, "fs_us": np.nan, "fs_day": np.nan, "fsa_ratio": np.nan, "fsa_rel": None}
        f = f[f.rel == f.rel.max()]
        tx = f[f.st == "TX"]
        fs_tx = tx.failed.sum() / (tx.planted.sum() + tx.failed.sum()) if len(tx) else np.nan
        fs_us = f.failed.sum() / (f.planted.sum() + f.failed.sum())
        tot = (f.planted.sum() + f.failed.sum()) / 1e6
        return {"fs_tx": float(fs_tx), "fs_us": float(fs_us), "fs_day": float((f.rel.max() - pd.Timestamp(y, 8, 1)).days),
                "fsa_ratio": float(math.log(tot) - lP) if tot > 0 else np.nan, "fsa_rel": f.rel.max()}

    @lru_cache(maxsize=None)
    def fsa_path(self, y, st="TX"):
        """(days from 1 Aug, failed share) for every FSA release of season y; None if none."""
        f = self.fsa[self.fsa.crop_year == y]
        if st != "US":
            f = f[f.st == st]
        if not len(f):
            return None
        g = f.groupby("rel")[["failed", "planted"]].sum()
        return ((g.index - pd.Timestamp(y, 8, 1)).days.values.astype(float), (g.failed / (g.failed + g.planted)).values)

    def fsa_final(self, y, st="TX"):
        """Season's final FSA failed share (January release; December accepted)."""
        p = self.fsa_path(y, st)
        if p is None or p[0][-1] < (pd.Timestamp(y, 12, 1) - pd.Timestamp(y, 8, 1)).days:
            return None
        return float(p[1][-1])

    def nass_aband(self, y, st="TX"):
        h, p = self.harv.get((y, st)), self.planted.get((y, st))
        return 1 - h / p if h and p and y < self.cur else None

    def project_failed(self, y, fs, day, train, pdsi=None, st="TX"):
        """Project the season's final failed share from an early FSA reading. Failed acres reach FSA late
        (more so since 2023), so the reading at day d is scaled by how much other seasons' failed share grew
        from the same day to their final release (median log ratio). 'nass' instead maps the reading (and
        Palmer) to NASS final abandonment."""
        if not np.isfinite(fs):
            return np.nan
        mode = CFG["fsa"]
        if mode == "raw":
            return fs
        if mode == "ratio":
            r = []
            pool = [z for z in train if self.fsa_path(z, st) is not None and self.fsa_final(z, st) is not None]
            if CFG.get("fsa_near"):                      # reporting has changed (failed acres filed later since 2023):
                pool = sorted(pool, key=lambda z: (abs(z - y), -z))[:CFG["fsa_near"]]   # nearest seasons only
            for z in pool:
                p, fin = self.fsa_path(z, st), self.fsa_final(z, st)
                if p is None or fin is None:
                    continue
                v = float(np.interp(day, p[0], p[1]))
                if v > 0:
                    r.append(math.log(fin / v))
            if len(r) < min(5, CFG.get("fsa_near") or 5):
                return fs
            return float(min(fs * math.exp(np.median(r)), 0.9))
        if mode == "nass":
            X, Y = [], []
            for z in train:
                p, A = self.fsa_path(z, st), self.nass_aband(z, st)
                if p is None or A is None:
                    continue
                v = float(np.interp(day, p[0], p[1]))
                lg = lambda q: math.log(max(q, 1e-3) / (1 - min(q, 0.999)))
                X.append([1, lg(v)] + ([self.pdsi_at(z, day)] if pdsi is not None else []))
                Y.append(lg(A))
            if len(Y) < 6:
                return fs
            b, *_ = np.linalg.lstsq(np.array(X), np.array(Y), rcond=None)
            lg = math.log(max(fs, 1e-3) / (1 - min(fs, 0.999)))
            z = b[0] + b[1] * lg + (b[2] * pdsi if pdsi is not None else 0)
            return float(1 / (1 + math.exp(-z)))
        return fs

    def pdsi_at(self, y, day):
        D = pd.Timestamp(y, 8, 1) + pd.Timedelta(days=int(day))
        return self.weather(y, D)["pdsi"]

    # ── classing (US, season to date) ──
    def _classing(self):
        s = load.classing_summary()
        u = s[(s.commodity == "Upland") & (s.period == "season") & s.st.notna() & (s.st != "US")]
        a = u.groupby(["crop_year", "week_end"]).bales.sum().reset_index().rename(columns={"crop_year": "cy", "week_end": "d"})
        a["src"] = "ams"
        o = pd.read_csv(os.path.join(load.D, "classing", "office.csv"))
        o["d"] = pd.to_datetime(o.report_date)
        o["cy"] = np.where(o.d.dt.month >= 8, o.d.dt.year, o.d.dt.year - 1)
        b = o.groupby(["cy", "d"]).season.sum().reset_index().rename(columns={"season": "bales"})
        b["src"] = "office"
        b = b[~b.cy.isin(set(a.cy))]
        # office totals are usable only when the main offices are all in the file for that season
        offs = o[o.season > 0].groupby("cy").office.agg(set)
        b = b[b.cy.map(lambda y: {"Abilene", "Lubbock", "Lamesa", "Memphis", "Macon"} <= offs.get(y, set()))]
        c = pd.concat([a, b], ignore_index=True)
        c = c[c.bales > 0].sort_values(["cy", "d"])
        c["bales"] = c.groupby("cy").bales.cummax()
        self.cls = c
        self.cls_final = c.groupby("cy").bales.max()
        self.cls_src = c.groupby("cy").src.first()
        self.cls_last = c.groupby("cy").d.max()

    @lru_cache(maxsize=None)
    def harvest(self, s, y):
        return model._harvest_daily(self.prog, REGION_HARVEST.get(s, s), y)

    def uprod(self, z, u):
        """NASS upland production for a state or a ginning region."""
        if u in GIN_REGIONS:
            v = [self.prod.get((z, s)) for s in GIN_REGIONS[u]]
            v = [x for x in v if x]
            return float(sum(v)) if v else None
        return self.prod.get((z, u))

    def conv(self, u, near, est_rb=None):
        """Production / final running bales for unit u (median of nearby seasons); with CFG gin_kconv = 'region' a
        state's ratio is its region's; with CFG gin_ksize the Texas / Southwest ratio depends on crop size."""
        uu = u
        if CFG.get("gin_kconv") == "region" and u not in GIN_REGIONS:
            uu = next((r for r, sts in GIN_REGIONS.items() if u in sts), u)
        ks = {z: self.uprod(z, uu) / self.gin_final[(z, uu)] for z in near if (z, uu) in self.gin_final.index and self.uprod(z, uu) and self.gin_final[(z, uu)] > 1000}
        if len(ks) < 3:
            return None
        if CFG.get("gin_ksize") and uu in ("TX", "R_SW") and est_rb:
            allz = {z: self.uprod(z, uu) / float(f) for (z, q), f in self.gin_final.items() if q == uu and z in self._ktrain and self.uprod(z, uu) and f > 1000}
            if len(allz) >= 8:
                fz = {z: float(self.gin_final[(z, uu)]) for z in allz}
                med = float(np.median(list(fz.values())))
                xs = np.log([fz[z] / med for z in allz]); ys = np.log(list(allz.values()))
                b = float(np.polyfit(xs, ys, 1)[0])
                a = float(np.median(ys - b * xs))
                return float(math.exp(a + b * math.log(est_rb / med)))
        return float(np.median(list(ks.values())))

    # ── classing by region: classing offices (West Texas = Lubbock, Lamesa, Abilene, Dumas; South Texas =
    #    Corpus Christi; rest) where the season has the full office set, else Texas vs rest by gin state ──
    WTX_OFFICES = ("Lubbock", "Lamesa", "Abilene", "Dumas")

    def _classing_regions(self):
        o = pd.read_csv(os.path.join(load.D, "classing", "office.csv"))
        o["d"] = pd.to_datetime(o.report_date)
        o["cy"] = np.where(o.d.dt.month >= 8, o.d.dt.year, o.d.dt.year - 1)
        offs = o[o.season > 0].groupby("cy").office.agg(set)
        ok = [y for y in offs.index if {"Abilene", "Lubbock", "Lamesa", "Memphis", "Macon", "Corpus Christi", "Dumas"} <= offs[y]]
        o = o[o.cy.isin(ok)].copy()
        o["reg"] = np.where(o.office.isin(self.WTX_OFFICES), "WTX", np.where(o.office == "Corpus Christi", "STX", "OTH"))
        a = o.groupby(["cy", "reg", "d"]).season.sum().reset_index().rename(columns={"season": "bales"})
        a["src"] = "office"
        s = load.classing_summary()
        u = s[(s.commodity == "Upland") & (s.period == "season") & s.st.notna() & (s.st != "US")].copy()
        u["reg"] = np.where(u.st == "TX", "TX", "OTH")
        b = u.groupby(["crop_year", "reg", "week_end"]).bales.sum().reset_index().rename(columns={"crop_year": "cy", "week_end": "d"})
        b["src"] = "state"
        c = pd.concat([a, b], ignore_index=True)
        c = c[c.bales > 0].sort_values(["src", "cy", "reg", "d"])
        c["bales"] = c.groupby(["src", "cy", "reg"]).bales.cummax()
        self.creg = c
        self.creg_last = c.groupby(["src", "cy"]).d.max()

    @lru_cache(maxsize=None)
    def creg_curve(self, src, y, reg):
        """Share of the region's season total classed on each day from 1 Aug (complete past seasons only)."""
        if (src, y) not in self.creg_last.index or y >= self.cur or self.creg_last[(src, y)] < pd.Timestamp(y + 1, 2, 1):
            return None
        x = self.creg[(self.creg.src == src) & (self.creg.cy == y) & (self.creg.reg == reg)]
        if not len(x):
            return None
        d0 = pd.Timestamp(y, 8, 1)
        tot = float(x.bales.max())
        v = np.maximum.accumulate(np.interp(np.arange(model._GRID), np.r_[0, (x.d - d0).dt.days.values], np.r_[0, x.bales.values / tot]))
        return v, tot

    def classing_region(self, y, D, train):
        """US upland from classing by region: each region's bales classed so far / share that region normally
        has classed at this stage of its harvest (Texas harvest for Texas regions, US harvest otherwise, one week
        lag), summed, then x the usual ratio of NASS upland to bales classed."""
        src = "office" if ("office", y) in self.creg_last.index else "state" if ("state", y) in self.creg_last.index else None
        if src is None:
            return np.nan, None
        X = self.creg[(self.creg.src == src) & (self.creg.cy == y) & (self.creg.d + pd.Timedelta(days=1) <= D)]
        if not len(X):
            return np.nan, None
        t = X.d.max()
        i = (t - pd.Timestamp(y, 8, 1)).days
        if i < 0 or i >= model._GRID:
            return np.nan, None
        tr = [z for z in train if self.creg_curve(src, z, "OTH") is not None]
        if len(tr) < 5:
            return np.nan, t
        regs = sorted(set(self.creg[(self.creg.src == src)].reg))
        tot_norm = {z: sum(self.creg_curve(src, z, r)[1] for r in regs if self.creg_curve(src, z, r) is not None) for z in tr}
        est, cover, parts = 0.0, 0.0, {}
        for r in regs:
            xr = X[(X.reg == r) & (X.d == t)]
            if not len(xr):
                continue
            cum = float(xr.bales.iloc[0])
            hs = "TX" if r in ("WTX", "STX", "TX") else "US"
            per = self.matched_share(lambda z: (self.creg_curve(src, z, r) or (None,))[0], hs, y, i, tr, lag=7)
            if len(per) < 4:
                continue
            fins = {z: self.creg_curve(src, z, r)[1] for z in per}
            share = self.size_share(per, fins, cum, reg=r, y=y, t=t) if CFG.get("size_cls") else self.size_share(per, fins, cum)
            if share < 0.10:
                continue
            ns = float(np.median([fins[z] / tot_norm[z] for z in per]))
            est += cum / share
            cover += ns
            parts[r] = cum / share
        if cover < 0.30:
            return np.nan, t
        ks = [self.final(z) / tot_norm[z] for z in tr if self.final(z)]
        k = float(np.median(ks))
        self._cls_parts[(y, t)] = {r: v * k / 1e6 for r, v in parts.items()}
        return math.log(est / cover * k / 1e6), t

    def tx_office_share(self, y, t, train):
        """Share of the Texas crop ginned by date t, built office by office: Texas bales split West / South by
        the classing offices' season-to-date totals (one week after t, classing trails the gin), each region
        divided by the share that region normally has classed by that calendar date. 1 / sum(f_r / s_r)."""
        if ("office", y) not in self.creg_last.index:
            return None
        tc = pd.Timestamp(t) + pd.Timedelta(days=7)
        X = self.creg[(self.creg.src == "office") & (self.creg.cy == y) & (self.creg.d <= tc) & self.creg.reg.isin(["WTX", "STX"])]
        if not len(X):
            return None
        d = X.d.max()
        cum = {r: float(X[(X.reg == r) & (X.d == d)].bales.max()) if len(X[(X.reg == r) & (X.d == d)]) else 0.0 for r in ("WTX", "STX")}
        tot = sum(cum.values())
        if tot <= 0:
            return None
        i = (d - pd.Timestamp(y, 8, 1)).days
        inv = 0.0
        for r in ("WTX", "STX"):
            sh = [self.creg_curve("office", z, r)[0][i] for z in train if self.creg_curve("office", z, r) is not None]
            sh = [v for v in sh if v > 0]
            if len(sh) < 4:
                return None
            inv += (cum[r] / tot) / float(np.median(sh))
        return 1 / inv if inv > 0 else None

    def matched_share(self, curve, hs, y, i, train, lag=7, late_ok=True):
        """{season: share of its final reached at the matching point}: matched on harvest progress (lagged)
        when harvest has started, otherwise by calendar date shifted by the planting delay (CFG late)."""
        hc = self.harvest(hs, y)
        hk = hc[max(i - lag, 0)] if hc is not None else None
        if CFG.get("cls_post") == "calendar" and (pd.Timestamp(y, 8, 1) + pd.Timedelta(days=int(i))).month in (12, 1, 2, 3):
            hk = None                                   # crop progress has ended: calendar pace
        per = {}
        for z in train:
            v = curve(z)
            if v is None:
                continue
            hz = self.harvest(hs, z)
            if hk is not None and hk >= 3 and hz is not None:
                j = int(np.searchsorted(hz, hk))
                if j < model._GRID and v[min(j + lag, model._GRID - 1)] > 0:
                    per[z] = float(v[min(j + lag, model._GRID - 1)])
            else:
                ii = int(np.clip(i - (self.delay(hs, y, z) if late_ok else 0), 0, model._GRID - 1))
                if v[ii] > 0:
                    per[z] = float(v[ii])
        return per

    def gin_cov(self, s, y, t):
        """Pace covariate for state s, season y, report date t (CFG gin_cov): wtx_rain = West Texas precipitation
        (in) from October through the last month published by t; gins_* = gin-count measures (if loaded)."""
        k = CFG.get("gin_cov")
        if k == "wtx_rain":
            ms = [(y, m) for m in (10, 11, 12) if pd.Timestamp(y, m, 1) + pd.offsets.MonthEnd(0) + pd.Timedelta(days=10) <= pd.Timestamp(t)]
            if not ms:
                return np.nan
            v = [self.pcpn.get(q) for q in ms]
            v = [x for x in v if x is not None and np.isfinite(x)]
            return float(np.sum(v)) if len(v) == len(ms) else np.nan
        if k and k.startswith("gins") and getattr(self, "gins", None) is not None:
            g1, g2 = self.gins.get((s, y - 1)), self.gins.get((s, y - 2))       # last season's count is known in May
            pl = self.planted.get((y, s)) if y < self.cur else planted_at(self, y, s, pd.Timestamp(t))
            if k == "gins_cap":                      # planted acres per active gin (last season's gins)
                return math.log(pl / g1) if pl and g1 else np.nan
            if k == "gins_chg":                      # change in active gins over the previous season
                return math.log(g1 / g2) if g1 and g2 else np.nan
        return np.nan

    def cov_adjust(self, per, s, y, t):
        """Map each past season's share to this season's covariate: share_z x exp(c (x_y - x_z)), c fitted across
        the past seasons (Texas only)."""
        if not CFG.get("gin_cov") or s not in CFG.get("gin_cov_states", ("TX",)):
            return per
        x = {z: self.gin_cov(s, z, pd.Timestamp(t) - pd.DateOffset(years=y - z)) for z in per}
        x0 = self.gin_cov(s, y, t)
        ok = [z for z in per if np.isfinite(x[z])]
        if not np.isfinite(x0) or len(ok) < 6:
            return per
        xs = np.array([x[z] for z in ok]); ls = np.log([per[z] for z in ok])
        if np.std(xs) <= 0:
            return per
        c = float(np.polyfit(xs, ls, 1)[0])
        return {z: (per[z] * math.exp(c * (x0 - x[z])) if z in ok else per[z]) for z in per}

    def pdsi_season(self, y):
        v = [self.pdsi.get((y, m)) for m in (6, 7, 8, 9)]
        v = [x for x in v if x is not None and np.isfinite(x)]
        return float(np.mean(v)) if v else np.nan

    def size_share(self, per, fins, cum, reg=None, y=None, t=None):
        """Median share, or with CFG size > 0 the share adjusted for crop size (big crops class/gin slower):
        log share_z = a + b log(final_z / median final), solved with the current season's own implied size."""
        z = list(per)
        ls = np.log([per[k] for k in z])
        if CFG.get("size_pdsi") and reg in ("TX", "WTX") and y is not None and len(z) >= 6:
            # West Texas crop size proxy known in season: Palmer index Jun-Sep (wet = big crop = slower pace)
            px = np.array([self.pdsi_season(k) for k in z])
            ok = np.isfinite(px)
            py = self.pdsi_season(y)
            if ok.sum() >= 6 and np.isfinite(py):
                c = float(np.clip(np.polyfit(px[ok], ls[ok], 1)[0], -0.2, 0.0))
                a = float(np.median(ls[ok] - c * px[ok]))
                return float(math.exp(a + c * py))
        late = t is not None and pd.Timestamp(t).month in (12, 1, 2, 3, 4)
        if CFG["size"] <= 0 or len(z) < 6 or float(np.exp(np.median(ls))) < CFG.get("size_min", 0.0) \
                or (CFG.get("size_dec") and not late):
            return float(np.exp(np.median(ls)))
        med = float(np.median([fins[k] for k in z]))
        lz = np.log([fins[k] / med for k in z])
        b = float(np.polyfit(lz, ls, 1)[0]) * CFG["size"]
        b = float(np.clip(b, -0.6, 0.0))
        a = float(np.median(ls - b * lz))
        # cum / share = est, share = exp(a + b log(est/med))  ->  log est = (log cum - a + b log med) / (1 + b)
        lest = (math.log(cum) - a + b * math.log(med)) / (1 + b)
        return float(math.exp(a + b * (lest - math.log(med))))

    # ── planting delay (days) vs another season, for the calendar part of the pace ──
    def _delays(self):
        p = self.prog
        out = {}
        for col, key in (("PLANTED", "planted"), ("BOLLS OPENING", "bolls")):
            if col not in p:
                continue
            for (s, y), x in p.dropna(subset=[col]).groupby(["state", "year"]):
                x = x.sort_values("week_ending")
                if x[col].max() < 50 or x[col].min() > 50:
                    continue
                d = np.interp(50, x[col].values, (x.week_ending - pd.Timestamp(y, 1, 1)).dt.days.values)
                out[(key, s, y)] = float(d)
        self._dl = out

    def delay(self, s, y, z):
        k = CFG.get("late")
        if not k:
            return 0
        a, b = self._dl.get((k, s, y)), self._dl.get((k, s, z))
        if a is None or b is None:
            a, b = self._dl.get((k, "US", y)), self._dl.get((k, "US", z))
        return int(round(a - b)) if a is not None and b is not None else 0

    # ── county-level drought (USDM counties weighted by FSA cotton acres, by region) ──
    def _county_drought(self):
        p = os.path.join(load.D, "drought", "usdm_cotton_region.csv")
        self.cdr = None
        if os.path.exists(p):
            c = pd.read_csv(p)
            c["week"] = pd.to_datetime(c.week)
            c["i2"] = c.d2 + c.d3 + c.d4                  # = D2 + 2 x D3 + 3 x D4 (categories)
            c["dsci"] = c.d0 + c.d1 + c.d2 + c.d3 + c.d4
            self.cdr = c

    def _gins(self):
        p = os.path.join(load.D, "ginning", "active_gins.csv")
        self.gins = None
        if os.path.exists(p):
            g = pd.read_csv(p, dtype={"county_fips": str})
            st = g[g.level == "state"].groupby(["state", "year"]).gins.max()
            self.gins = {(s_, int(y)): float(v) for (s_, y), v in st.items()}

    def county_drought(self, y, D):
        if self.cdr is None:
            return {}
        end = min(D - pd.Timedelta(days=2), pd.Timestamp(y, 10, 31))
        w = self.cdr[(self.cdr.week >= pd.Timestamp(y, 3, 1)) & (self.cdr.week <= end)]
        out = {}
        for reg, g in w.groupby("region"):
            out[f"cd_{reg}_d2"] = float(g.d2.mean())
            out[f"cd_{reg}_i2"] = float(g.i2.mean())
            out[f"cd_{reg}_dsci"] = float(g.dsci.mean())
            # late-season weight: June–August only (when abandonment and yield are set)
            gs = g[g.week.dt.month.isin([6, 7, 8])]
            out[f"cd_{reg}_i2s"] = float(gs.i2.mean()) if len(gs) else np.nan
            out[f"cd_{reg}_ac"] = float(g.acres.iloc[-1])
        us = out.get("cd_US_ac")
        for reg in ("WTX", "RTX", "SW", "DELTA", "SE", "WEST"):
            out[f"sh_{reg}"] = out.get(f"cd_{reg}_ac", 0.0) / us if us else np.nan
        return out

    @lru_cache(maxsize=None)
    def cls_share_daily(self, y):
        x = self.cls[self.cls.cy == y]
        if y >= self.cur or not len(x) or self.cls_last[y] < pd.Timestamp(y + 1, 2, 1):
            return None                       # season not complete in the file
        d0 = pd.Timestamp(y, 8, 1)
        xs = np.r_[0, (x.d - d0).dt.days.values]
        ys = np.r_[0, x.bales.values / self.cls_final[y]]
        return np.maximum.accumulate(np.interp(np.arange(model._GRID), xs, ys))

    def classing(self, y, D, train):
        x = self.cls[(self.cls.cy == y) & (self.cls.d + pd.Timedelta(days=1) <= D)]
        if not len(x):
            return np.nan, None
        t = x.d.max()
        cum = float(x.bales.iloc[-1])
        i = (t - pd.Timestamp(y, 8, 1)).days
        if i < 0 or i >= model._GRID:
            return np.nan, None
        hc = self.harvest("US", y)
        hk = hc[max(i - 7, 0)] if hc is not None else None             # bales reach the office ~1 week after harvest
        per = {}
        for z in train:
            v = self.cls_share_daily(z)
            if v is None:
                continue
            hz = self.harvest("US", z)
            if hk is not None and hk >= 3 and hz is not None:
                j = int(np.searchsorted(hz, hk))
                if j < model._GRID and v[min(j + 7, model._GRID - 1)] > 0:
                    per[z] = v[min(j + 7, model._GRID - 1)]
            elif v[i] > 0:
                per[z] = v[i]
        if len(per) < 4:
            return np.nan, t
        share = float(np.median(list(per.values())))
        if share < 0.10:
            return np.nan, t
        src = self.cls_src.get(y, "ams")
        ks = [self.final(z) / self.cls_final[z] for z in train if self.final(z) and z in self.cls_final.index
              and self.cls_src.get(z) == src and self.cls_share_daily(z) is not None]
        if len(ks) < 3:
            ks = [self.final(z) / self.cls_final[z] for z in train if self.final(z) and self.cls_share_daily(z) is not None]
        return math.log(cum / share * float(np.median(ks)) / 1e6), t

    # ── NASS ginnings by state (harvest-lag pace, model.gin_pace) ──
    def _ginnings(self):
        g = pd.read_csv(os.path.join(load.D, "ginning", "ginnings.csv"))
        e = pd.read_csv(os.path.join(load.D, "ginning", "ginnings_esmis.csv"))
        e = e[~((e.item == "pima_rb") & (e.value < 10))]
        e = e[~e.year.isin(set(g.year))].drop(columns=["release"], errors="ignore")
        raw = pd.concat([g, e], ignore_index=True)
        w = model._upland_ginnings(raw)
        w = w[w.state != "US"]
        # seasons from the report archive have no May final: the season's last report stands for it
        add = []
        for (y, s), x in w.groupby(["year", "state"]):
            if not (x.period == "MAY").any() and y < self.cur:
                last = x.sort_values("ref_date").iloc[-1]
                if last.ref_date >= pd.Timestamp(y + 1, 1, 15):
                    add.append({"year": y, "state": s, "period": "MAY", "up": x.up.max(), "ref_date": pd.Timestamp(y + 1, 5, 1)})
        if add:
            a = pd.DataFrame(add)
            if CFG.get("gin_fix", True):
                # the archive's last report (usually March) stands short of the May final: scale those seasons' state
                # finals so that US production / running bales matches the seasons that have the NASS May final
                real = w[w.period == "MAY"].groupby("year").up.sum()
                ref = float(np.median([self.prod[(y_, "US")] / v for y_, v in real.items() if self.prod.get((y_, "US"))]))
                for y_, g_ in a.groupby("year"):
                    tot = float(g_.up.sum()) + float(real.get(y_, 0.0))
                    if self.prod.get((y_, "US")) and tot > 0:
                        f_ = self.prod[(y_, "US")] / tot / ref
                        if f_ > 1:
                            a.loc[g_.index, "up"] = g_.up * f_
            w = pd.concat([w, a], ignore_index=True)
        # ginning regions (cross-border ginning nets out): pseudo-states R_*
        reg = []
        for rc, sts in GIN_REGIONS.items():
            x = w[w.state.isin(sts)]
            if not len(x):
                continue
            g_ = x.groupby(["year", "period", "ref_date"]).up.sum().reset_index()
            g_["state"] = rc
            reg.append(g_)
        if reg:
            w = pd.concat([w] + reg, ignore_index=True)
        self.gin = w
        self.gin_final = w[w.period == "MAY"].groupby(["year", "state"]).up.max()
        self.gin_states = sorted(set(w.state) - set(GIN_REGIONS))

    @lru_cache(maxsize=None)
    def gin_curve(self, s, y):
        return model._gin_share_daily(self.gin, s, y)

    def gin_share_at(self, s, y, t, past):
        """{season: share of its final ginned at the matching point} - model.gin_pace (harvest progress with a lag
        that lengthens through the season; calendar share blended in from December), with the calendar part
        shifted by the planting delay when CFG late is set."""
        i = (pd.Timestamp(t) - pd.Timestamp(y, 8, 1)).days
        if i < 0 or i >= model._GRID:
            return {}
        sc = {z: self.gin_curve(s, z) for z in past}
        sc = {z: v for z, v in sc.items() if v is not None}
        cal = {}
        for z, v in sc.items():
            ii = int(np.clip(i - self.delay(s, y, z), 0, model._GRID - 1))
            if v[ii] > 0:
                cal[z] = float(v[ii])
        stage = model._gin_stage(t)
        k = model.GIN_LAG[stage]
        hc = self.harvest(s, y)
        hv = {}
        if CFG.get("gin_post") == "calendar" and stage in ("dec", "late"):
            hc = None                                   # crop progress has ended: calendar pace only
        if hc is not None:
            hk = hc[max(i - 7 * k, 0)]
            if hk >= 3:
                for z, v in sc.items():
                    hz = self.harvest(s, z)
                    if hz is None:
                        continue
                    j = int(np.searchsorted(hz, hk))
                    if j < model._GRID and v[min(j + 7 * k, model._GRID - 1)] > 0:
                        hv[z] = float(v[min(j + 7 * k, model._GRID - 1)])
        if len(cal) < 4:
            return {}
        if len(hv) < 4:
            return cal
        if stage in ("dec", "late"):
            return {z: math.sqrt(hv[z] * cal[z]) for z in hv if z in cal}
        return hv

    def gin_finished(self, s, y, t):
        """State finished ginning: the last two semi-monthly increments both slowed and the latest is <= 3% of the total."""
        x = self.gin[(self.gin.year == y) & (self.gin.state == s) & (self.gin.period != "MAY") & (self.gin.ref_date <= t)].sort_values("ref_date")
        up = x.up.values
        if len(up) < 4 or up[-1] <= 1000:
            return False
        inc = np.diff(np.r_[0, up])
        return bool(inc[-1] < inc[-2] < inc[-3] and inc[-1] <= 0.03 * up[-1])

    def gin_pace_ratio(self, s, y, t):
        """2-report average ginning rate (bales/day) / the season's peak 2-report rate so far; lagged harvest %."""
        x = self.gin[(self.gin.year == y) & (self.gin.state == s) & (self.gin.period != "MAY") & (self.gin.ref_date <= t)].sort_values("ref_date")
        if len(x) < 3:
            return None, None
        d = (x.ref_date - pd.Timestamp(y, 8, 1)).dt.days.values.astype(float)
        up = x.up.values.astype(float)
        d, up = np.r_[0.0, d], np.r_[0.0, up]
        rates = [(up[k] - up[k - 2]) / max(d[k] - d[k - 2], 1) for k in range(2, len(up))]
        if not rates or max(rates) <= 0:
            return None, None
        h = self.harvest(s, y)
        i = (pd.Timestamp(t) - pd.Timestamp(y, 8, 1)).days - 7
        return rates[-1] / max(rates), (float(h[min(max(i, 0), model._GRID - 1)]) if h is not None else None)

    PEAK_BUCKETS = (0.25, 0.40)

    @lru_cache(maxsize=None)
    def peak_tails(self, y):
        """Median share still to come by pace-vs-peak bucket (<25%, 25-40%), other seasons, states > 100k bales."""
        r = {0: [], 1: []}
        for (z, s), f in self.gin_final.items():
            if z == y or z >= self.cur or f < 100000:
                continue
            x = self.gin[(self.gin.year == z) & (self.gin.state == s) & (self.gin.period != "MAY")].sort_values("ref_date")
            seen = set()
            for t, u in zip(x.ref_date, x.up):
                pr, h = self.gin_pace_ratio(s, z, t)
                if pr is None or h is None or h < 80 or u <= 0:
                    continue
                b = 0 if pr < self.PEAK_BUCKETS[0] else 1 if pr < self.PEAK_BUCKETS[1] else None
                if b is not None and b not in seen:
                    r[b].append(float(f) / float(u) - 1)
                    seen.add(b)
        return {b: (float(np.median(v)) if v else None) for b, v in r.items()}

    def gin_peak_tail(self, s, y, t):
        """Tail to add when the state's pace has fallen below CFG gin_peak of its season peak (harvest >= 80%), else None."""
        pr, h = self.gin_pace_ratio(s, y, t)
        thr = CFG.get("gin_peak", 0.25)
        if pr is None or h is None or h < 80 or pr >= thr:
            return None
        tails = self.peak_tails(y)
        return tails[0] if pr < self.PEAK_BUCKETS[0] else tails[1]

    @lru_cache(maxsize=None)
    def gin_tail(self, y):
        """Median share still to come after the finished signal, other seasons (all states)."""
        r = []
        for (z, s), f in self.gin_final.items():
            if z == y or z >= self.cur:
                continue
            x = self.gin[(self.gin.year == z) & (self.gin.state == s) & (self.gin.period != "MAY")].sort_values("ref_date")
            for t in x.ref_date:
                if self.gin_finished(s, z, t):
                    r.append(float(f) / float(x[x.ref_date == t].up.iloc[0]) - 1)
                    break
        return float(np.median(r)) if r else 0.0

    def ginnings(self, y, D, train):
        x = self.gin[(self.gin.year == y) & (self.gin.period != "MAY") & (self.gin.ref_date + pd.Timedelta(days=8) <= D)]
        if not len(x):
            return np.nan, None
        t = x.ref_date.max()
        if CFG.get("gin_avg2") and model._gin_stage(t) in ("dec", "late"):
            ts = sorted(x.ref_date.unique())[-2:]
            if len(ts) == 2 and (pd.Timestamp(ts[1]) - pd.Timestamp(ts[0])).days <= 20:
                a, _ = self._ginnings_at(y, x, pd.Timestamp(ts[0]), train)
                b, _ = self._ginnings_at(y, x, pd.Timestamp(ts[1]), train)
                if not (np.isnan(a) or np.isnan(b)):
                    return (a + b) / 2, t
        return self._ginnings_at(y, x, t, train)

    def _ginnings_at(self, y, x, t, train):
        past = [z for z in train if (z, "TX") in self.gin_final.index]
        near = sorted(past, key=lambda z: abs(z - y))[:6]
        est, cover, parts = 0.0, 0.0, {}
        self._ktrain = set(past)
        units = list(GIN_REGIONS) if CFG.get("gin_region") else self.gin_states
        for s in units:
            ps = [self.uprod(z, s) / self.prod.get((z, "US")) for z in near if self.uprod(z, s) and self.prod.get((z, "US"))]
            if not ps:
                continue
            ns = float(np.mean(ps))
            if ns < 0.005:
                continue
            uc = x[(x.state == s) & (x.ref_date == t)].up
            if not len(uc) or float(uc.iloc[0]) <= 0:
                continue
            fin_tail = self.gin_peak_tail(s, y, t) if CFG.get("gin_fin") == "peak" else (self.gin_tail(y) if CFG.get("gin_fin") and self.gin_finished(s, y, t) else None)
            if fin_tail is not None:
                ks = [self.prod.get((z, s)) / self.gin_final[(z, s)] for z in near if (z, s) in self.gin_final.index and self.prod.get((z, s)) and self.gin_final[(z, s)] > 1000]
                if len(ks) >= 3:
                    v = float(uc.iloc[0]) * (1 + fin_tail) * float(np.median(ks))
                    est += v
                    cover += ns
                    parts[s] = v / 1e6
                    continue
            per = self.gin_share_at(s, y, t, past)
            if len(per) < 4:
                continue
            fins = {z: float(self.gin_final[(z, s)]) for z in per if (z, s) in self.gin_final.index}
            per = {z: v for z, v in per.items() if z in fins}
            if len(per) < 4:
                continue
            per = self.cov_adjust(per, s, y, t)
            share = self.size_share(per, fins, float(uc.iloc[0]), reg=s, y=y, t=t)
            if CFG.get("gin_tx_office") and s == "R_SW" and model._gin_stage(t) in ("dec", "late"):
                so = self.tx_office_share(y, t, past)
                if so is not None:
                    share = so
            if share < 0.10:
                continue
            kc = self.conv(s, near, float(uc.iloc[0]) / share)
            if kc is None:
                continue
            v = float(uc.iloc[0]) / share * kc
            est += v
            cover += ns
            parts[s] = v / 1e6
        if cover < 0.30:
            return np.nan, t
        self._gin_parts[(y, t)] = parts
        return math.log(est / cover / 1e6), t


# ───────────────────────── evidence models ─────────────────────────
SPECS_DROUGHT = {"agd": ["txd2x"],                        # Ag in Drought: TX cotton-area D2-D4 x TX share
                 "us_d2": ["cd_US_d2"], "us_i2": ["cd_US_i2"], "us_dsci": ["cd_US_dsci"],
                 "wtx_i2": ["wtx_i2x"], "wtx_d2": ["wtx_d2x"],
                 "reg_i2": ["reg_i2"], "wtx_oth_i2": ["wtx_i2x", "oth_i2x"],
                 "wtx_i2s": ["wtx_i2sx"], "agd_s": ["txd2sx"], "agd_i2s": ["txi2sx"], "us_i2s": ["cd_US_i2s"], "agd_wtx": ["txd2x", "wtx_i2x"]}


def specs():
    sp = {"drought": SPECS_DROUGHT[CFG["drought"]], "palmer": ["pdsi"] + (["pdsi_h"] if CFG.get("extreme") is not None else []),
          "ratings": ["txcix"], "acreage": ["fs_txx", "txcix"]}   # FSA abandonment + Texas condition for yield
    env = {k: v.split(",") for k, v in json.loads(os.environ.get("REFINED_SPECS", "{}")).items()}
    sp.update(env)
    return sp


SPECS = specs()
WMODE = os.environ.get("REFINED_WMODE", "indep")


def features(I, y, m, today=None, train=None):
    D = asof(y, m, today)
    lP = wasde_at(I.W, "Planted", y, D)
    if lP is None:
        return None
    lP = math.log(lP)
    r = {"year": y, "m": m, "D": D, "lP": lP, "txsh": I.tx_share(y)}
    r.update(I.weather(y, D))
    r.update(I.ratings(y, D) if m != 5 else {"txci": np.nan, "usci": np.nan, "txpvp": np.nan, "uspvp": np.nan, "ratings_to": None})
    r.update(I.acreage(y, D, lP) if m not in (5, 6, 7) else {"fs_tx": np.nan, "fs_us": np.nan, "fs_day": np.nan, "fsa_ratio": np.nan, "fsa_rel": None})
    r["fs_tx_raw"] = r["fs_tx"]
    r.update(I.county_drought(y, D))
    r["txd2x"] = r["txsh"] * r["txd2"]
    r["txd2sx"] = r["txsh"] * r["txd2s"]
    r["txi2sx"] = r["txsh"] * r["txi2s"]
    if "cd_WTX_i2" in r:
        r["wtx_i2x"] = r.get("sh_WTX", np.nan) * r["cd_WTX_i2"]
        r["wtx_d2x"] = r.get("sh_WTX", np.nan) * r["cd_WTX_d2"]
        r["wtx_i2sx"] = r.get("sh_WTX", np.nan) * r["cd_WTX_i2s"]
        oth = [g for g in ("RTX", "SW", "DELTA", "SE", "WEST") if f"cd_{g}_i2" in r]
        r["oth_i2x"] = sum(r.get(f"sh_{g}", 0) * r[f"cd_{g}_i2"] for g in oth)
        r["reg_i2"] = r["wtx_i2x"] + r["oth_i2x"]
    ex = CFG.get("extreme")
    if ex == "quad":                                   # smooth: extra curvature on the dry side, no threshold
        r["pdsi_h"] = -min(r["pdsi"], 0.0) ** 2 / 4 if np.isfinite(r["pdsi"]) else np.nan
    else:
        r["pdsi_h"] = min(r["pdsi"] - ex, 0.0) if ex is not None and np.isfinite(r["pdsi"]) else np.nan
    r["txcix"] = r["txsh"] * r["txci"]
    r["fs_txx"] = r["txsh"] * r["fs_tx"]
    T = I.final(y)
    r["target"] = math.log(T / 1e6) if T else np.nan
    r["usda_all"] = wasde_at(I.W, "Production", y, D)
    return r


def ols_fit(df, cols):
    X = np.c_[np.ones(len(df)), df[cols].values.astype(float)]
    yv = (df.target - df.lP).values
    b, *_ = np.linalg.lstsq(X, yv, rcond=None)
    return b


def ols_pred(b, row, cols):
    return row["lP"] + float(b @ np.r_[1, np.array([row[c] for c in cols], float)])


def robust_moments(p, e):
    """Second moments of two error series; winsorised at 2.5 robust s.d. when ROBUST."""
    p, e = np.asarray(p, float), np.asarray(e, float)
    if ROBUST and len(p) >= 6:
        def w(x):
            s = 1.4826 * np.median(np.abs(x - np.median(x))) or np.std(x) or 1e-6
            return np.clip(x, -2.5 * s, 2.5 * s)
        p, e = w(p), w(e)
    return float(np.mean(p * p)), float(np.mean(e * e)), float(np.mean(p * e))


def weight(p, e):
    vp, ve, c = robust_moments(p, e)
    if WMODE == "indep":
        return float(vp / (vp + ve)) if vp + ve > 0 else 0.0
    den = vp + ve - 2 * c
    if den <= 1e-9:
        return 0.0
    return float(np.clip((vp - c) / den, 0.0, 1.0))


def weight_corr(p, e):
    vp, ve, c = robust_moments(p, e)
    den = vp + ve - 2 * c
    return float(np.clip((vp - c) / den, 0.0, 1.0)) if den > 1e-9 else 0.0


# ───────────────────────── abandonment step (acreage evidence) ─────────────────────────
# Texas production = Texas planted x (1 - abandonment) x yield per harvested acre; rest of US = planted x
# bales per planted acre. Abandonment (NASS final, logit) from drought, Palmer and Texas condition, trained on
# every season from 2001; the FSA failed share so far, read against the same release date in nearby seasons,
# adjusts that drought prior (seasons with FSA data, from 2014).
AB_SPECS = {"d": ["agd"], "dp": ["agd", "pdsi"], "dc": ["agd", "txci"], "dpc": ["agd", "pdsi", "txci"],
            "c": ["cd"], "cp": ["cd", "pdsi"], "cc": ["cd", "txci"], "cpc": ["cd", "pdsi", "txci"],
            "cs": ["cds"], "csc": ["cds", "txci"], "cspc": ["cds", "pdsi", "txci"], "pc": ["pdsi", "txci"]}
_PL_REL = {"YEAR - MAR ACREAGE": (3, 31), "YEAR - JUN ACREAGE": (6, 30), "YEAR - AUG FORECAST": (8, 12), "YEAR - SEP FORECAST": (9, 12),
           "YEAR - OCT FORECAST": (10, 12), "YEAR - NOV FORECAST": (11, 12), "YEAR - DEC FORECAST": (12, 12), "YEAR - JAN ACREAGE": (13, 12)}


def _lg(p):
    p = min(max(p, 0.01), 0.97)
    return math.log(p / (1 - p))


def _il(z):
    return 1 / (1 + math.exp(-z))


def planted_at(I, y, st, D):
    """NASS upland planted for state st as published by date D (Acreage / Crop Production); final for past
    seasons that have no in-season figure in the file."""
    x = I.ann[(I.ann.year == y) & (I.ann.state == st) & (I.ann.item == "upland_planted")]
    best, key = None, None
    for _, r in x.iterrows():
        md = _PL_REL.get(r.period)
        if md is None:
            continue
        rel = pd.Timestamp(y + (md[0] > 12), (md[0] - 1) % 12 + 1, md[1])
        if rel <= D and (key is None or rel > key):
            best, key = float(r.value), rel
    if best is None:
        best = I.planted.get((y, st)) if y < I.cur else None
    return best


def aband_rows(I, m, today):
    rows = []
    for y in range(2001, I.cur + 1):
        D = asof(y, m, today if y == I.cur else None)
        if y == I.cur and pd.Timestamp(y + (m < 5), m, 1) > today:
            continue
        w = I.weather(y, D)
        end = min(D - pd.Timedelta(days=2), pd.Timestamp(y, 10, 31))
        a = I.dr[(I.dr.location == "TX") & (I.dr.week >= pd.Timestamp(y, 5, 1)) & (I.dr.week <= end)]
        rt = I.ratings(y, D)
        cd = I.county_drought(y, D)
        f = I.acreage(y, D, 0.0) if m not in (5, 6, 7) else {"fs_tx": np.nan, "fs_day": np.nan}
        tpl, upl = planted_at(I, y, "TX", D), planted_at(I, y, "US", D)
        r = {"year": y, "m": m, "agd": float((a.d2 + a.d3).mean()) if len(a) else np.nan, "pdsi": w["pdsi"],
             "txci": rt.get("txci", np.nan), "cd": cd.get("cd_WTX_i2", np.nan), "cds": cd.get("cd_WTX_i2s", np.nan),
             "fs": f["fs_tx"], "fs_day": f["fs_day"], "tpl": tpl, "upl": upl}
        if y < I.cur:
            pl, hv, pr = I.planted.get((y, "TX")), I.harv.get((y, "TX")), I.prod.get((y, "TX"))
            upr, uplf = I.prod.get((y, "US")), I.planted.get((y, "US"))
            r.update({"A": 1 - hv / pl if pl and hv else np.nan, "Y": pr * 480 / hv if pr and hv else np.nan,
                      "R": (upr - pr) / (uplf - pl) if upr and pr and uplf and pl else np.nan})
        rows.append(r)
    return pd.DataFrame(rows)


def fsa_anom(I, y, fs, day, train):
    """FSA Texas failed share vs the same release date in the nearest seasons (logit gap): positive = more
    failed acres reported than usual by this date. Nearest seasons only, since filing has come later since 2023."""
    if not np.isfinite(fs) or not np.isfinite(day):
        return np.nan
    v = []
    for z in sorted([z for z in train if I.fsa_path(z) is not None], key=lambda z: (abs(z - y), -z))[:CFG.get("fsa_near", 6)]:
        p = I.fsa_path(z)
        v.append(_lg(float(np.interp(day, p[0], p[1]))))
    return _lg(fs) - float(np.mean(v)) if len(v) >= 3 else np.nan


def aband_model(I, m, today, spec, use_fsa=True):
    """Leave-one-season-out abandonment, Texas yield and rest-of-US yield for month m -> production (log million
    bales) by season, plus the abandonment and its logit error spread."""
    T = aband_rows(I, m, today)
    cols = AB_SPECS[spec]
    out = {}
    for i, r in T.iterrows():
        y = int(r.year)
        tr = T[(T.year != y) & T.A.notna()].dropna(subset=cols)
        if any(not np.isfinite(r[c]) for c in cols) or len(tr) < 8:
            continue
        X = np.c_[np.ones(len(tr)), tr[cols].values.astype(float)]
        zt = np.array([_lg(a) for a in tr.A])
        b, *_ = np.linalg.lstsq(X, zt, rcond=None)
        z = float(b @ np.r_[1, r[cols].values.astype(float)])
        res = zt - X @ b
        # FSA adjustment of the drought prior: residual ~ c x (failed share vs same date, nearby seasons)
        if use_fsa and np.isfinite(r.fs):
            trf = [(int(q.year), q) for _, q in tr.iterrows() if np.isfinite(q.fs)]
            xs, ys = [], []
            for k, (zy, q) in enumerate(trf):
                an = fsa_anom(I, zy, q.fs, q.fs_day, [w for w in T.year if w != zy and w != y and w < I.cur])
                if np.isfinite(an):
                    xs.append(an)
                    ys.append(res[list(tr.year).index(zy)])
            an0 = fsa_anom(I, y, r.fs, r.fs_day, [w for w in T.year if w != y and w < I.cur])
            if len(xs) >= 6 and np.isfinite(an0):
                xs, ys = np.array(xs), np.array(ys)
                c = float(np.clip(xs @ ys / (xs @ xs), 0, 2)) if xs @ xs > 0 else 0.0
                z += c * an0
        A = _il(z)
        # Texas lb per harvested acre ~ Texas condition; rest of US bales per planted acre: nearest seasons
        ty = T[(T.year != y) & T.Y.notna() & T.txci.notna()]
        if np.isfinite(r.txci) and len(ty) >= 8:
            by = np.polyfit(ty.txci, np.log(ty.Y), 1)
            Y = math.exp(np.polyval(by, r.txci))
        else:
            Y = float(np.median(ty.Y))
        rr = T[(T.year != y) & T.R.notna()]
        rr = rr.iloc[np.argsort(np.abs(rr.year.values - y))[:6]]
        Rv = float(np.median(rr.R))
        if not (r.tpl and r.upl):
            continue
        P = r.tpl * (1 - A) * Y / 480 + (r.upl - r.tpl) * Rv
        out[y] = {"lp": math.log(P / 1e6), "A": A, "z": z, "Y": Y, "R": Rv, "tx": r.tpl * (1 - A) * Y / 480 / 1e6,
                  "rest": (r.upl - r.tpl) * Rv / 1e6, "sig": tuple(round(float(r[c]), 4) for c in cols) + (round(float(r.fs), 4) if np.isfinite(r.fs) else None,),
                  "Atrue": r.get("A")}
    return out


_UP_REL = {"AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12, "JAN": 1}


def usda_upland(I, y, D):
    """USDA US upland production published by D (million bales): NASS upland forecast (Aug-Jan Crop Production),
    else WASDE all cotton x last season's final upland/all ratio."""
    x = I.ann[(I.ann.year == y) & (I.ann.state == "US") & (I.ann.item == "upland_prod") & I.ann.period.str.endswith("FORECAST")]
    best, key = None, None
    for _, r in x.iterrows():
        mon = _UP_REL.get(r.period.replace("YEAR - ", "").replace(" FORECAST", ""))
        if mon is None:
            continue
        rel = pd.Timestamp(y + (mon < 5), mon, 12)
        if rel <= D and (key is None or rel > key):
            best, key = float(r.value) / 1e6, rel
    wa = wasde_at(I.W, "Production", y, D)
    wrel = max([t for t, _ in wasde_series(I.W, "Production", y) if t <= D], default=None)
    if best is not None and (wrel is None or key >= wrel - pd.Timedelta(days=3)):
        return best
    if wa is None:
        return best
    u, a = I.prod.get((y - 1, "US")), I.all_prod.get((y - 1, "US"))
    return wa * (u / a) if u and a else best


def evidence_table(I, years, today=None):
    """Evidence estimates (log million bales) for every season x month: regressions left-one-season-out,
    pace estimates with each season's own pace left out."""
    rows = []
    for y in years:
        for m in MONTHS:
            if y == I.cur and pd.Timestamp(y + (m < 5), m, 1) > today:
                continue
            f = features(I, y, m, today if y == I.cur else None)
            if f is not None:
                rows.append(f)
    F = pd.DataFrame(rows)
    hist = sorted(F[F.target.notna()].year.unique())
    SP = specs()
    # FSA: project the season's final Texas failed share from the reading so far (other seasons only)
    for idx, row in F[F.fs_tx_raw.notna()].iterrows():
        train = [z for z in hist if z != row.year]
        F.loc[idx, "fs_tx"] = I.project_failed(int(row.year), float(row.fs_tx_raw), float(row.fs_day), train,
                                               pdsi=float(row.pdsi) if CFG.get("fsa_pdsi") else None)
        F.loc[idx, "fs_us_proj"] = I.project_failed(int(row.year), float(row.fs_us), float(row.fs_day), train, st="US")
    F["fs_txx"] = F.txsh * F.fs_tx
    for k, cols in SP.items():
        F[k] = np.nan
        for m in MONTHS:
            Fm = F[F.m == m]
            ok = Fm.dropna(subset=cols)
            if k == "ratings" and m == 5 or k == "acreage" and m in (5, 6, 7):
                continue
            tr_all = ok[ok.target.notna()]
            if tr_all.year.nunique() < MIN_YEARS:
                continue
            for idx, row in ok.iterrows():
                tr = tr_all[tr_all.year != row.year]
                c = cols
                if "pdsi_h" in cols and (tr.pdsi_h < 0).sum() < CFG.get("extreme_min", 3):
                    c = [x for x in cols if x != "pdsi_h"]       # extreme-drought slope needs enough dry seasons
                b = ols_fit(tr, c)
                F.loc[idx, k] = ols_pred(b, row, c)
    if CFG.get("acreage") == "aband":
        F["acreage"] = np.nan
        F["acreage_sig"] = None
        I._aband = {}
        for m in MONTHS:
            if (m - 5) % 12 < (CFG.get("aband_from", 8) - 5) % 12:
                continue
            res = aband_model(I, m, today, CFG.get("aband_spec", "dpc"), CFG.get("aband_fsa", True))
            I._aband[m] = res
            for idx in F[F.m == m].index:
                v = res.get(int(F.at[idx, "year"]))
                if v:
                    F.at[idx, "acreage"] = v["lp"]
                    F.at[idx, "acreage_sig"] = str(v["sig"])
                    F.at[idx, "ab_hat"] = v["A"]
        if CFG.get("aband_reg"):
            # abandonment (drought-conditioned, FSA-adjusted) as the input of a production-per-planted-acre regression,
            # with Texas condition: yield and abandonment errors offset, which the planted x (1-A) x yield product misses
            F["abx"] = F.txsh * F.ab_hat
            cols = ["abx", "txcix"] if CFG["aband_reg"] == "ci" else ["abx"]
            F["acreage"] = np.nan
            for m in MONTHS:
                ok = F[(F.m == m)].dropna(subset=cols)
                tr_all = ok[ok.target.notna()]
                if tr_all.year.nunique() < MIN_YEARS:
                    continue
                for idx, row in ok.iterrows():
                    b = ols_fit(tr_all[tr_all.year != row.year], cols)
                    F.loc[idx, "acreage"] = ols_pred(b, row, cols)
    # USDA upland as evidence (Aug-Jan), less its median log error at that month in the other seasons
    F["usda_raw"] = [math.log(v) if (v := usda_upland(I, int(y), D)) else np.nan for y, D in zip(F.year, F.D)]
    F.loc[F.m.isin([5, 6, 7]), "usda_raw"] = np.nan
    F["usda"] = np.nan
    F["usda_to"] = [None if pd.isna(v) else f"{v:.5f}" for v in F.usda_raw]
    for m in MONTHS:
        sel = (F.m == m) & F.usda_raw.notna()
        err = (F.loc[sel, "usda_raw"] - F.loc[sel, "target"])
        for idx in F[sel].index:
            o = err.drop(idx).dropna()
            if len(o) >= MIN_YEARS:
                F.loc[idx, "usda"] = F.loc[idx, "usda_raw"] - float(np.median(o))
    # pace: share curves from every other season
    for k, fn in (("classing", I.classing_region if CFG["cls"] == "region" else I.classing), ("ginnings", I.ginnings)):
        F[k] = np.nan
        F[k + "_to"] = None
        for idx, row in F[F.m.isin([10, 11, 12, 1])].iterrows():
            train = [z for z in hist if z != row.year] if row.year in hist else hist
            v, t = fn(int(row.year), row.D, train)
            F.loc[idx, k] = v
            F.loc[idx, k + "_to"] = t
    # bias of the pace estimates at each month (median of other seasons' misses)
    for k in ("classing", "ginnings"):
        for m in (10, 11, 12, 1):
            sel = (F.m == m) & F[k].notna()
            err = (F.loc[sel, k] - F.loc[sel, "target"])
            for idx in F[sel].index:
                o = err.drop(idx).dropna()
                if len(o) >= MIN_YEARS:
                    F.loc[idx, k] = F.loc[idx, k] - float(np.median(o))
    return F


def chain(F, years_hist, steps=None):
    """Sequential update month by month: start from last month's estimate and fold in each piece of
    evidence that carries something new this month (an input that has not changed since last month -
    ratings after the season ends, drought after October, no new FSA release - is not counted twice).
    For each past season the weights are estimated without it; the current season uses all past seasons."""
    F = F.sort_values(["year", "m"]).copy()
    F["mi"] = F.m.map({m: i for i, m in enumerate(MONTHS)})
    post, steps_log, W_used = {}, {}, {}
    prev_ev = {}                                  # (year, step) -> evidence value last used
    for mi, m in enumerate(MONTHS):
        Fm = F[F.mi == mi].set_index("year")
        cur_p = {y: post[(y, mi - 1)] for y in Fm.index if mi > 0 and (y, mi - 1) in post}
        log = {y: [] for y in Fm.index}
        for step, m0 in (steps or STEPS):
            if (m0 - 5) % 12 > (m - 5) % 12 or step not in Fm:
                continue
            ev = {y: float(v) for y, v in Fm[step].items() if pd.notna(v)}
            # what the evidence is made of: the regression's inputs, or the pace estimate itself
            SP = specs()
            if step == "acreage" and CFG.get("acreage") == "aband":
                sig = {y: Fm.at[y, "acreage_sig"] for y in ev}
            else:
                sig = {y: (tuple(round(float(Fm.at[y, c]), 6) for c in SP[step]) if step in SP else str(Fm.at[y, step + "_to"])) for y in ev}
            fresh = {y for y in ev if prev_ev.get((y, step)) != sig[y]}
            for y in list(fresh):                 # first evidence of the season is taken as it is
                if y not in cur_p:
                    cur_p[y] = ev[y]
                    log[y].append((step, 1.0, ev[y]))
                    prev_ev[(y, step)] = sig[y]
                    fresh.discard(y)
            both = [y for y in years_hist if y in fresh and y in cur_p and pd.notna(Fm.target.get(y))]
            if len(both) < MIN_YEARS:
                continue
            pe = {y: cur_p[y] - Fm.target[y] for y in both}
            ee = {y: ev[y] - Fm.target[y] for y in both}
            wf = weight_corr if step == "usda" else weight      # USDA's errors move with ours: allow for the correlation
            W_used.setdefault(mi, {})[step] = wf([pe[y] for y in both], [ee[y] for y in both])
            new_p = dict(cur_p)
            for y in fresh:
                if y not in cur_p:
                    continue
                if y in years_hist:
                    tr = [z for z in both if z != y]
                    w = wf([pe[z] for z in tr], [ee[z] for z in tr]) if len(tr) >= MIN_YEARS else 0.0
                else:
                    w = W_used[mi][step]
                new_p[y] = cur_p[y] + w * (ev[y] - cur_p[y])
                log[y].append((step, w, ev[y]))
                prev_ev[(y, step)] = sig[y]
            cur_p = new_p
        for y, v in cur_p.items():
            post[(y, mi)] = v
            steps_log[(y, mi)] = log.get(y, [])
    F["post"] = [post.get((y, mi), np.nan) for y, mi in zip(F.year, F.mi)]
    F["steps"] = [steps_log.get((y, mi), []) for y, mi in zip(F.year, F.mi)]
    return F, W_used


def tmult(n):
    from math import sqrt
    try:
        from scipy import stats
        return float(stats.t.ppf(0.975, n - 1)) * sqrt(1 + 1 / n)
    except Exception:
        return 2.0 * sqrt(1 + 1 / n)


def band(e, row=None):
    """(lower, upper) half-widths in log terms from other seasons' errors e = estimate - final.
    sym: t x RMSE both sides. semi: each side from the errors on that side (upper from under-estimates)."""
    e = np.asarray(e, float)
    n = len(e)
    k = tmult(n)
    if CFG["band"] == "semi" and n >= 8:
        lo = math.sqrt(2 * np.mean(np.maximum(e, 0) ** 2))
        hi = math.sqrt(2 * np.mean(np.minimum(e, 0) ** 2))
        return k * lo, k * hi
    r = float(np.sqrt(np.mean(e ** 2)))
    return k * r, k * r


def error_stats(F, years, col):
    """By month: RMSE, mean / median absolute miss, smallest / largest miss, bias, over / under count, 95% coverage (%)."""
    out = {}
    for m in MONTHS:
        x = F[(F.m == m) & F.year.isin(years) & F[col].notna() & F.target.notna()]
        if len(x) < 4:
            continue
        e = (x[col] - x.target).values
        cov = [(-band(np.delete(e, i))[1] <= e[i] <= band(np.delete(e, i))[0]) for i in range(len(e))]
        out[MLAB[m]] = {"n": int(len(e)), "rmse": round(float(np.sqrt(np.mean(e ** 2))) * 100, 2), "mae": round(float(np.mean(np.abs(e))) * 100, 2),
                        "median_abs": round(float(np.median(np.abs(e))) * 100, 2), "min": round(float(e.min()) * 100, 1),
                        "max": round(float(e.max()) * 100, 1), "bias": round(float(e.mean()) * 100, 2),
                        "over": int((e > 0).sum()), "under": int((e < 0).sum()), "cov95": round(float(np.mean(cov)), 3)}
    return out


def accuracy(F, years, col="post"):
    """By month: RMSE (%), R2 of the level, 95% coverage with a band set from the other seasons' errors."""
    out = {}
    for mi, m in enumerate(MONTHS):
        x = F[(F.m == m) & F.year.isin(years) & F[col].notna() & F.target.notna()]
        if len(x) < 4:
            continue
        e = (x[col] - x.target).values
        rmse = float(np.sqrt(np.mean(e ** 2)))
        P, T = np.exp(x[col].values), np.exp(x.target.values)
        r2 = float(1 - np.sum((P - T) ** 2) / np.sum((T - T.mean()) ** 2))
        cov, wid = [], []
        for i in range(len(e)):
            lo, hi = band(np.delete(e, i))
            cov.append(-hi <= e[i] <= lo)
            wid.append(lo + hi)
        out[MLAB[m]] = {"n": int(len(e)), "rmse_pct": round(rmse * 100, 2), "mae_pct": round(float(np.mean(np.abs(e))) * 100, 2),
                        "bias_pct": round(float(np.mean(e)) * 100, 2), "r2": round(r2, 3), "cov95": round(float(np.mean(cov)), 3),
                        "width_pct": round(float(np.mean(wid)) * 100, 1)}
    return out


STATE_NAMES = {"TX": "Texas", "GA": "Georgia", "AR": "Arkansas", "MS": "Mississippi", "MO": "Missouri", "AL": "Alabama", "NC": "North Carolina"}


def comments(I, F, cur, today, latest, usda_up):
    """Plain-language status lines from the latest ginnings and harvest data (rebuilt every run)."""
    g = I.gin[(I.gin.year == cur) & (I.gin.period != "MAY") & (I.gin.ref_date + pd.Timedelta(days=8) <= today)]
    if not len(g):
        return None
    t = g.ref_date.max()
    t1 = t - pd.DateOffset(years=1)
    lines = []

    def cum_at(s, y, d):
        x = I.gin[(I.gin.year == y) & (I.gin.state == s) & (I.gin.period != "MAY")].sort_values("ref_date")
        if not len(x):
            return None
        d0 = pd.Timestamp(y, 8, 1)
        return float(np.interp((pd.Timestamp(d) - d0).days, np.r_[0, (x.ref_date - d0).dt.days.values], np.r_[0, x.up.values]))

    for s, name in STATE_NAMES.items():
        c, c1 = cum_at(s, cur, t), cum_at(s, cur - 1, t1)
        if not c:
            continue
        h, h1 = I.harvest(s, cur), I.harvest(s, cur - 1)
        i = (pd.Timestamp(t) - pd.Timestamp(cur, 8, 1)).days
        hn = float(h[min(i, model._GRID - 1)]) if h is not None else None
        hl = float(h1[min(i, model._GRID - 1)]) if h1 is not None else None
        pr, _ = I.gin_pace_ratio(s, cur, t)
        parts = []
        if hn is not None:
            parts.append(f"harvest {hn:.0f}%" + (f" (last year {hl:.0f}%)" if hl is not None else ""))
        if c1:
            parts.append(f"ginned {c / 1e3:,.0f}k bales, {(c / c1 - 1) * 100:+.0f}% vs last year")
        if hn is not None and hl is not None and c1 and hn >= hl + 5 and c < 0.9 * c1:
            status = "harvest ahead of last year but ginning behind, which points to a smaller crop"
        elif hn is not None and hl is not None and c1 and abs(hn - hl) < 5 and c < 0.85 * c1:
            status = "ginning behind last year at a similar stage of harvest, which points to a smaller crop"
        elif hn is not None and hl is not None and c1 and abs(hn - hl) < 5 and c > 1.15 * c1:
            status = "ginning ahead of last year at a similar stage of harvest, which points to a larger crop"
        elif pr is not None and pr >= 0.6:
            status = "ginning still close to its peak pace, more to come"
        elif pr is not None and pr < 0.25 and (hn or 0) >= 80:
            status = "ginning well below its peak pace, close to final"
        elif pr is not None:
            status = "ginning slowing from its peak"
        elif hn is not None and hn >= 95:
            status = "harvest nearly done, ginning continues"
        else:
            status = None
        txt = "; ".join(parts) + (f": {status}." if status else ".")
        lines.append({"state": name, "text": txt[:1].upper() + txt[1:]})
    # overall: what ginnings and classing say vs our estimate and USDA
    last = F[(F.year == cur) & (F.ginnings.notna() | F.classing.notna())].sort_values("mi")
    hard = []
    if len(last):
        r = last.iloc[-1]
        for k, lab in (("ginnings", "ginnings"), ("classing", "classing")):
            if pd.notna(r.get(k)):
                hard.append((lab, math.exp(r[k])))
    overall = None
    if hard and latest:
        lo, hi = min(v for _, v in hard), max(v for _, v in hard)
        rng = f"about {lo:.1f}m" if hi - lo < 0.15 else f"about {lo:.1f}–{hi:.1f}m"
        rel = "below" if hi < latest["central"] - 0.2 else "above" if lo > latest["central"] + 0.2 else "close to"
        overall = (f"Ginnings and classing so far point to {rng} bales, {rel} our estimate of {latest['central']:.2f}m"
                   + (f" and USDA's {usda_up:.2f}m" if usda_up else "") + ". Our estimate also weighs acreage, crop condition"
                   + (" and USDA's forecast" if usda_up else "") + "; the hard data carry more weight as the harvest is ginned.")
    return {"as_of": t.strftime("%Y-%m-%d"), "overall": overall, "states": lines}


def run(today=None):
    today = pd.Timestamp(today or date.today())
    I = Inputs()
    cur = I.cur
    years = list(range(FIRST, cur + 1))
    hist = [y for y in years if I.final(y)]
    F = evidence_table(I, years, today)
    Fm_, Wmodel = chain(F, hist, [st for st in STEPS if st[0] != "usda"])      # independent: no USDA
    F, Wfull = chain(F, hist)
    F["post_model"] = Fm_.set_index(["year", "m"]).post.reindex(list(zip(F.year, F.m))).values
    F["steps_model"] = list(Fm_.set_index(["year", "m"]).steps.reindex(list(zip(F.year, F.m))).values)
    F["usda_all_target"] = [math.log(I.all_prod.get((y, "US")) / 1e6) if y < cur and I.all_prod.get((y, "US")) else np.nan for y in F.year]

    # error at each month (all past seasons) → band for the current season
    sd, errs = {}, {}
    for mi, m in enumerate(MONTHS):
        x = F[(F.m == m) & F.year.isin(hist) & F.post.notna()]
        if len(x) >= MIN_YEARS:
            e = (x.post - x.target).values
            sd[m] = (float(np.sqrt(np.mean(e ** 2))), len(e))
            errs[m] = e

    def stage_rows(y, live, col="post", stc="steps"):
        rows, seen = [], []
        for _, r in F[F.year == y].sort_values("mi").iterrows():
            if pd.isna(r[col]) or r.m not in sd:
                continue
            x = F[(F.m == r.m) & F.year.isin(hist) & F[col].notna() & ((F.year != y) if not live else True)]
            e = (x[col] - x.target).values           # past season: band from the other seasons only
            klo, khi = band(e)
            ev = []
            for st, w, v in r[stc]:
                if LABEL[st] not in ev:
                    ev.append(LABEL[st])
            for e in ev:
                if e not in seen:
                    seen.append(e)
            rows.append({"month": MLAB[r.m], "date": r.D.strftime("%Y-%m-%d"), "central": round(math.exp(r[col]), 3),
                         "lo95": round(math.exp(r[col] - klo), 3), "hi95": round(math.exp(r[col] + khi), 3),
                         "new_evidence": ev, "evidence": list(seen)})
        return rows

    stages = stage_rows(cur, True)
    independent = stage_rows(cur, True, "post_model", "steps_model")
    # what each evidence group read through, latest stage
    lastF = F[(F.year == cur)].sort_values("mi").iloc[-1]
    thru = {"drought": lastF.drought_to, "ratings": lastF.ratings_to, "fsa": lastF.fsa_rel,
            "classing": lastF.get("classing_to"), "ginnings": lastF.get("ginnings_to")}
    thru = {k: (pd.Timestamp(v).strftime("%Y-%m-%d") if v is not None and not (isinstance(v, float) and math.isnan(v)) else None) for k, v in thru.items()}
    # USDA upland by month for the overlay: NASS upland forecasts from August; May–July WASDE all cotton less USDA Pima
    usda = []
    a = I.ann[(I.ann.year == cur) & (I.ann.state == "US")]
    pima = a[(a.item == "pima_prod") & a.period.str.contains("FORECAST")]
    pima0 = float(pima.sort_values("load_time").value.iloc[0]) / 1e6 if len(pima) else None
    for rel, v in wasde_series(I.W, "Production", cur):
        if rel > today:
            continue
        mon = rel.month
        up = a[(a.item == "upland_prod") & (a.period == f"YEAR - {rel.strftime('%b').upper()} FORECAST")]
        if len(up):
            usda.append({"date": rel.strftime("%Y-%m-%d"), "month": rel.strftime("%b"), "upland": round(float(up.value.iloc[-1]) / 1e6, 3), "all": v, "basis": "nass"})
        elif pima0 is not None and mon in (5, 6, 7):
            usda.append({"date": rel.strftime("%Y-%m-%d"), "month": rel.strftime("%b"), "upland": round(v - pima0, 3), "all": v, "basis": "wasde_less_pima"})
    latest = stages[-1] if stages else None
    regions, reg_diag = None, None
    try:
        import regional
        S_r, agg_r, us_r = regional.build(I, F, hist, today)
        us_r = regional.add_usda(us_r, F, hist)
        regions = regional.current_table(agg_r, us_r, cur)
        reg_diag = (agg_r, us_r)
    except Exception as e:
        print("regional build skipped:", e)
    try:
        notes = comments(I, F, cur, today, latest, usda[-1]["upland"] if usda else None)
    except Exception as e:
        print("comments skipped:", e)
        notes = None
    out = {"crop_year": cur, "asof": today.strftime("%Y-%m-%d"), "unit": "million 480-lb bales, US upland",
           "latest": latest, "stages": stages, "independent": independent, "comments": notes, "regions": regions,
           "independent_latest": independent[-1] if independent else None, "usda": usda, "inputs_through": thru,
           "pima_usda": round(float(pima.sort_values("load_time").value.iloc[-1]) / 1e6, 3) if len(pima) else None,
           "compare": {"crop_year": cur - 1, "stages": stage_rows(cur - 1, False),
                       "final": round(I.final(cur - 1) / 1e6, 3) if I.final(cur - 1) else None},
           "variables": ["US Drought Monitor by county (D2–D4 intensity), weighted by FSA cotton acres: West Texas cotton counties, June to August",
                         "NOAA climate divisions: Palmer drought index, West Texas High Plains and Low Rolling Plains",
                         "USDA planted acres (WASDE, by report month)",
                         "NASS crop condition ratings: Texas",
                         "USDA US upland production forecast (NASS Crop Production / WASDE), August to January, in the combined estimate only",
                         "Texas abandonment from Ag in Drought (Texas cotton area in D2–D4) and USDA FSA failed acres against the same date in past seasons, with NASS planted and harvested acres history",
                         "USDA AMS upland bales classed, season to date, by classing office (West Texas, South Texas, rest of US)",
                         "NASS Cotton Ginnings by state, upland running bales, grouped into ginning regions, with NASS harvest progress",
                         "Target: NASS final US upland production"]}
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    json.dump(out, open(OUT, "w"), indent=1)

    # ── private diagnostics ──
    os.makedirs(CACHE, exist_ok=True)
    no17 = [y for y in hist if y != 2017]
    F["usda_err"] = np.log(F.usda_all) - F.usda_all_target
    diag = {"years": hist, "robust": ROBUST, "weights_current": {MLAB[MONTHS[k]]: {s: round(w, 3) for s, w in v.items()} for k, v in Wfull.items()},
            "sd_log": {MLAB[m]: round(v[0], 4) for m, v in sd.items()},
            "acc_all": accuracy(F, hist), "acc_no2017": accuracy(F, no17)}
    for k in ("drought", "palmer", "ratings", "acreage", "classing", "ginnings"):
        diag[f"acc_{k}"] = accuracy(F, hist, k)
    u = F[F.year.isin(hist) & F.usda_all.notna()].copy()
    u["usda_post"] = np.log(u.usda_all)
    u["target_save"] = u.target
    u["target"] = u.usda_all_target
    diag["acc_usda_all"] = accuracy(u, hist, "usda_post")
    diag["acc_usda_all_no2017"] = accuracy(u, no17, "usda_post")
    tab = F[F.year.isin(hist)][["year", "m", "post", "target", "drought", "palmer", "ratings", "acreage", "classing", "ginnings"]].copy()
    for c in ["post", "target", "drought", "palmer", "ratings", "acreage", "classing", "ginnings"]:
        tab[c] = np.exp(tab[c]).round(3)
    diag["by_season"] = {int(y): {MLAB[int(r.m)]: {c: (None if pd.isna(r[c]) else float(r[c])) for c in ["post", "drought", "palmer", "ratings", "acreage", "classing", "ginnings"]}
                                  | {"final": float(r.target)} for _, r in g.iterrows()} for y, g in tab.groupby("year")}
    cr = {}
    for _, r in F[F.year == cur].iterrows():
        d = {k: (round(math.exp(r[k]), 3) if pd.notna(r.get(k)) else None) for k in ("drought", "palmer", "ratings", "acreage", "classing", "ginnings")}
        d.update({"fs_tx_raw": r.get("fs_tx_raw"), "fs_tx_proj": r.get("fs_tx"), "fs_us_raw": r.get("fs_us"), "fs_us_proj": r.get("fs_us_proj"),
                  "pdsi": r.get("pdsi"), "wtx_i2s": r.get("cd_WTX_i2s"), "us_i2s": r.get("cd_US_i2s"), "txci": r.get("txci"), "planted": math.exp(r.lP)})
        ct, gt = r.get("classing_to"), r.get("ginnings_to")
        d["classing_regions"] = I._cls_parts.get((cur, ct)) if ct is not None else None
        d["ginnings_states"] = I._gin_parts.get((cur, gt)) if gt is not None else None
        cr[MLAB[int(r.m)]] = d
    diag["current_readings"] = cr
    diag["weights_model_only"] = {MLAB[MONTHS[k]]: {s_: round(w, 3) for s_, w in v.items()} for k, v in Wmodel.items()}
    diag["errors"] = {tag: {"model_only": error_stats(F, ys, "post_model"), "usda": error_stats(F, ys, "usda_raw"),
                            "combined": error_stats(F, ys, "post")} for tag, ys in (("all", hist), ("ex2017", no17))}
    # Texas abandonment for the record (best model on abandonment itself), central and 95% from leave-one-out logit errors
    ab = {}
    for m in MONTHS:
        if (m - 5) % 12 < (CFG.get("aband_from", 8) - 5) % 12 or not any(F[(F.year == cur)].m == m):
            continue
        for spec in dict.fromkeys([CFG.get("aband_report", "dpc"), CFG.get("aband_spec", "d")]):
            res = aband_model(I, m, today, spec, CFG.get("aband_fsa", True))
            if cur not in res:
                continue
            e = np.array([v["z"] - _lg(v["Atrue"]) for y, v in res.items() if y < cur and pd.notna(v.get("Atrue"))])
            k, sd_ = tmult(len(e)), float(np.sqrt(np.mean(e ** 2)))
            z = res[cur]["z"]
            ab.setdefault(MLAB[m], {})[spec] = {"central": round(_il(z), 3), "lo95": round(_il(z - k * sd_), 3), "hi95": round(_il(z + k * sd_), 3),
                                               "tx_crop": round(res[cur]["tx"], 3), "rest": round(res[cur]["rest"], 3)}
    diag["tx_abandonment"] = ab
    diag["cfg"] = CFG
    if reg_diag is not None:
        agg_r, us_r = reg_diag
        diag["regional"] = {tag: {k: error_stats(us_r.assign(target=us_r.target), ys, k) for k in ("prior", "merged", "combined")}
                            for tag, ys in (("all", hist), ("ex2017", no17))}
        diag["regional_by_region"] = {rg: {MLAB[int(m)]: {"prior": round(float(np.sqrt(np.mean(((x.prior - x.target) ** 2).dropna()))) * 100, 1),
                                                           "merged": round(float(np.sqrt(np.mean(((x.merged - x.target) ** 2).dropna()))) * 100, 1)}
                                          for m, x in g[g.year.isin(hist)].groupby("m")} for rg, g in agg_r.groupby("reg")}
    diag["current_steps"] = {MLAB[int(r.m)]: [(s, round(w, 3), round(math.exp(v), 3)) for s, w, v in r.steps] for _, r in F[F.year == cur].iterrows()}
    json.dump(diag, open(os.path.join(CACHE, "diagnostics.json"), "w"), indent=1, default=str)
    F.to_pickle(os.path.join(CACHE, "table.pkl"))
    return out, diag


if __name__ == "__main__":
    o, d = run(os.environ.get("ASOF"))
    L = o["latest"]
    print(f"refined {L['month']} {L['central']:.2f}m (95% {L['lo95']:.2f}-{L['hi95']:.2f}) | stages:",
          ", ".join(f"{s['month']} {s['central']:.2f}" for s in o["stages"]))
