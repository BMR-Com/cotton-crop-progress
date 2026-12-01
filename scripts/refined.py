#!/usr/bin/env python3
"""
One US upland crop estimate, refined month by month (May -> January).

Each month starts from the previous month's estimate and folds in the evidence that has arrived,
in order of how hard it is:
  weather   - share of Texas / US cotton area in D2-D4 drought (Mar -> Oct), West Texas Palmer index
  ratings   - crop condition (Texas, US), from June
  acreage   - FSA failed share in Texas and FSA reported acres vs USDA planted, from August
  classing  - upland bales classed so far / share normally classed at this point of the harvest, from October
  ginnings  - NASS upland bales ginned / share normally ginned at this stage of harvest (harvest-lag method
              of model.gin_pace), from October
All in log production. Each update weights the new evidence against the running estimate by their
out-of-sample errors at that month in past seasons, allowing for the two being correlated
(w = (Vp - C) / (Vp + Ve - 2C)). The 95% range at each month is the out-of-sample error of the final
estimate at that month. Seasons are left out one at a time.

Outputs: data/refined/refined.json (outputs only, merged into docs/data/crop.json by build.py).
Diagnostics (backtest, weights): .cache/refined/diagnostics.json (not committed).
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
MONTHS = [5, 6, 7, 8, 9, 10, 11, 12, 1]
MLAB = {5: "May", 6: "Jun", 7: "Jul", 8: "Aug", 9: "Sep", 10: "Oct", 11: "Nov", 12: "Dec", 1: "Jan"}
FIRST = 2010                                     # first season with USDA planted acres by report month
ROBUST = True                                    # winsorise errors when estimating weights (limits one-off seasons like 2017)
STEPS = [("drought", 5), ("palmer", 5), ("ratings", 6), ("acreage", 8), ("classing", 10), ("ginnings", 10)]
LABEL = {"drought": "Weather", "palmer": "Weather", "ratings": "Crop ratings", "acreage": "FSA acreage", "classing": "Classing", "ginnings": "Ginnings"}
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


class Inputs:
    def __init__(self):
        self.ann = load.annual()
        self.cond, self.prog = load.nass_weekly()
        self.cur = int(self.cond.year.max())
        a = pd.read_csv(os.path.join(load.D, "drought", "cotton_area_drought.csv"))
        a["week"] = pd.to_datetime(a.week)
        self.dr = a
        c = pd.read_csv(os.path.join(load.D, "westtx", "climdiv.csv"))
        c = c[(c.element == "pdsi") & (c.value > -9.9)]
        self.pdsi = c.groupby(["year", "month"]).value.mean()
        f = pd.read_csv(os.path.join(load.D, "fsa", "fsa_cotton_state.csv"))
        f = f[f.type.str.upper().str.contains("UPLAND") & ~f.type.str.upper().str.contains("SEED")].copy()
        f["rel"] = pd.to_datetime(f.release)
        f["st"] = f.state.str.upper().map(load.NAME_STATE)
        self.fsa = f
        self.W = wasde()
        self.prod = load.pick(self.ann, "upland_prod", final_only=True)
        self.planted = load.pick(self.ann, "upland_planted", final_only=True)
        self.all_prod = load.pick(self.ann, "all_prod", final_only=True)
        self._classing()
        self._ginnings()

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
        return {"txd2": float(tx.mean()) if len(tx) else np.nan, "usd2": float(us.mean()) if len(us) else np.nan,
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
            return {"fs_tx": np.nan, "fsa_ratio": np.nan, "fsa_rel": None}
        f = f[f.rel == f.rel.max()]
        tx = f[f.st == "TX"]
        fs_tx = tx.failed.sum() / (tx.planted.sum() + tx.failed.sum()) if len(tx) else np.nan
        tot = (f.planted.sum() + f.failed.sum()) / 1e6
        return {"fs_tx": float(fs_tx), "fsa_ratio": float(math.log(tot) - lP) if tot > 0 else np.nan, "fsa_rel": f.rel.max()}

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
        return model._harvest_daily(self.prog, s, y)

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
            w = pd.concat([w, pd.DataFrame(add)], ignore_index=True)
        self.gin = w
        self.gin_final = w[w.period == "MAY"].groupby(["year", "state"]).up.max()
        self.gin_states = sorted(set(w.state))

    def ginnings(self, y, D, train):
        x = self.gin[(self.gin.year == y) & (self.gin.period != "MAY") & (self.gin.ref_date + pd.Timedelta(days=8) <= D)]
        if not len(x):
            return np.nan, None
        t = x.ref_date.max()
        past = [z for z in train if (z, "TX") in self.gin_final.index]
        near = sorted(past, key=lambda z: abs(z - y))[:6]
        est, cover = 0.0, 0.0
        for s in self.gin_states:
            ps = [self.prod.get((z, s)) / self.prod.get((z, "US")) for z in near if self.prod.get((z, s)) and self.prod.get((z, "US"))]
            if not ps:
                continue
            ns = float(np.mean(ps))
            if ns < 0.005:
                continue
            uc = x[(x.state == s) & (x.ref_date == t)].up
            if not len(uc):
                continue
            gp = model.gin_pace(self.gin, self.prog, s, y, t, past)
            if not gp or gp["share"] < 0.10:
                continue
            ks = [self.prod.get((z, s)) / self.gin_final[(z, s)] for z in near if (z, s) in self.gin_final.index and self.prod.get((z, s)) and self.gin_final[(z, s)] > 1000]
            if len(ks) < 3:
                continue
            est += float(uc.iloc[0]) / gp["share"] * float(np.median(ks))
            cover += ns
        if cover < 0.30:
            return np.nan, t
        return math.log(est / cover / 1e6), t


# ───────────────────────── evidence models ─────────────────────────
SPECS = {k: v.split(",") for k, v in json.loads(os.environ.get("REFINED_SPECS", "{}")).items()} or \
    {"drought": ["txd2x"], "palmer": ["pdsi"], "ratings": ["txcix"], "acreage": ["fs_txx"]}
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
    r.update(I.acreage(y, D, lP) if m not in (5, 6, 7) else {"fs_tx": np.nan, "fsa_ratio": np.nan, "fsa_rel": None})
    r["txd2x"] = r["txsh"] * r["txd2"]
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


# ───────────────────────── backtest + chain ─────────────────────────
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
    for k, cols in SPECS.items():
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
                b = ols_fit(tr, cols)
                F.loc[idx, k] = ols_pred(b, row, cols)
    # pace: share curves from every other season
    for k, fn in (("classing", I.classing), ("ginnings", I.ginnings)):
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


def chain(F, years_hist):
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
        for step, m0 in STEPS:
            if MONTHS.index(m0) > mi or step not in Fm:
                continue
            ev = {y: float(v) for y, v in Fm[step].items() if pd.notna(v)}
            # what the evidence is made of: the regression's inputs, or the pace estimate itself
            sig = {y: (tuple(round(float(Fm.at[y, c]), 6) for c in SPECS[step]) if step in SPECS else str(Fm.at[y, step + "_to"])) for y in ev}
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
            W_used.setdefault(mi, {})[step] = weight([pe[y] for y in both], [ee[y] for y in both])
            new_p = dict(cur_p)
            for y in fresh:
                if y not in cur_p:
                    continue
                if y in years_hist:
                    tr = [z for z in both if z != y]
                    w = weight([pe[z] for z in tr], [ee[z] for z in tr]) if len(tr) >= MIN_YEARS else 0.0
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
        cov = []
        for i in range(len(e)):
            o = np.delete(e, i)
            s = float(np.sqrt(np.mean(o ** 2)))
            cov.append(abs(e[i]) <= tmult(len(o)) * s)
        out[MLAB[m]] = {"n": int(len(e)), "rmse_pct": round(rmse * 100, 2), "mae_pct": round(float(np.mean(np.abs(e))) * 100, 2),
                        "bias_pct": round(float(np.mean(e)) * 100, 2), "r2": round(r2, 3), "cov95": round(float(np.mean(cov)), 3)}
    return out


def run(today=None):
    today = pd.Timestamp(today or date.today())
    I = Inputs()
    cur = I.cur
    years = list(range(FIRST, cur + 1))
    hist = [y for y in years if I.final(y)]
    F = evidence_table(I, years, today)
    F, Wfull = chain(F, hist)
    F["usda_all_target"] = [math.log(I.all_prod.get((y, "US")) / 1e6) if y < cur and I.all_prod.get((y, "US")) else np.nan for y in F.year]

    # error at each month (all past seasons) → band for the current season
    sd = {}
    for mi, m in enumerate(MONTHS):
        x = F[(F.m == m) & F.year.isin(hist) & F.post.notna()]
        if len(x) >= MIN_YEARS:
            e = (x.post - x.target).values
            sd[m] = (float(np.sqrt(np.mean(e ** 2))), len(e))

    def stage_rows(y, live):
        rows, seen = [], []
        for _, r in F[F.year == y].sort_values("mi").iterrows():
            if pd.isna(r.post) or r.m not in sd:
                continue
            s, n = sd[r.m]
            if not live:                                   # past season: band from the other seasons only
                x = F[(F.m == r.m) & F.year.isin(hist) & (F.year != y) & F.post.notna()]
                e = (x.post - x.target).values
                s, n = float(np.sqrt(np.mean(e ** 2))), len(e)
            k = tmult(n) * s
            ev = []
            for st, w, v in r.steps:
                if LABEL[st] not in ev:
                    ev.append(LABEL[st])
            for e in ev:
                if e not in seen:
                    seen.append(e)
            rows.append({"month": MLAB[r.m], "date": r.D.strftime("%Y-%m-%d"), "central": round(math.exp(r.post), 3),
                         "lo95": round(math.exp(r.post - k), 3), "hi95": round(math.exp(r.post + k), 3),
                         "new_evidence": ev, "evidence": list(seen)})
        return rows

    stages = stage_rows(cur, True)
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
    out = {"crop_year": cur, "asof": today.strftime("%Y-%m-%d"), "unit": "million 480-lb bales, US upland",
           "latest": latest, "stages": stages, "usda": usda, "inputs_through": thru,
           "pima_usda": round(float(pima.sort_values("load_time").value.iloc[-1]) / 1e6, 3) if len(pima) else None,
           "compare": {"crop_year": cur - 1, "stages": stage_rows(cur - 1, False),
                       "final": round(I.final(cur - 1) / 1e6, 3) if I.final(cur - 1) else None},
           "variables": ["US Drought Monitor: share of Texas and US cotton area in D2–D4, March to October",
                         "NOAA climate divisions: Palmer drought index, West Texas High Plains and Low Rolling Plains",
                         "USDA planted acres (WASDE, by report month)",
                         "NASS crop condition ratings: Texas and US",
                         "USDA FSA reported acres: Texas failed share and US reported acres",
                         "USDA AMS upland bales classed, season to date",
                         "NASS Cotton Ginnings by state, upland running bales, with NASS harvest progress",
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
    diag["current_steps"] = {MLAB[int(r.m)]: [(s, round(w, 3), round(math.exp(v), 3)) for s, w, v in r.steps] for _, r in F[F.year == cur].iterrows()}
    json.dump(diag, open(os.path.join(CACHE, "diagnostics.json"), "w"), indent=1, default=str)
    F.to_pickle(os.path.join(CACHE, "table.pkl"))
    return out, diag


if __name__ == "__main__":
    o, d = run(os.environ.get("ASOF"))
    L = o["latest"]
    print(f"refined {L['month']} {L['central']:.2f}m (95% {L['lo95']:.2f}-{L['hi95']:.2f}) | stages:",
          ", ".join(f"{s['month']} {s['central']:.2f}" for s in o["stages"]))
