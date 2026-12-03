"""
Texas abandonment built from counties (diagnostic / regional input).

logit(county abandonment, NASS harvested/planted) - the county's own normal (other seasons) = pooled slopes on the
county's drought intensity (USDM D2+2xD3+3xD4: June->date and March->date, vs the county's normal) and the county's
FSA failed share vs the same release date in nearby seasons (from 2012). Weighted by planted acres, each season
left out. Counties with no drought reading take the West Texas cotton-area reading. Aggregated with planted-acre
weights to West Texas (High Plains + Low Rolling Plains) and Texas.
"""
import math, os
import numpy as np
import pandas as pd
import load

WEST = ("NORTHERN HIGH PLAINS", "SOUTHERN HIGH PLAINS", "NORTHERN LOW PLAINS", "SOUTHERN LOW PLAINS")


def _lg(p):
    p = min(max(p, 0.01), 0.97)
    return math.log(p / (1 - p))


def _il(z):
    return 1 / (1 + math.exp(-z))


class County:
    def __init__(self, I):
        self.I = I
        n = pd.read_csv(os.path.join(load.D, "westtx", "nass_county.csv"), dtype={"county_fips": str})
        n = n[(n.planted > 0) & n.harvested.notna()].copy()
        n["fips"] = n.county_fips.str.zfill(5)
        n = n[~n.fips.str.endswith(("998", "999", "000"))]          # combined / other counties
        n = n.groupby(["year", "fips"]).agg(planted=("planted", "sum"), harvested=("harvested", "sum"), district=("district", "first")).reset_index()
        n["A"] = (1 - n.harvested / n.planted).clip(0, 0.99)
        n["west"] = n.district.astype(str).str.upper().isin(WEST)
        self.n = n
        p = os.path.join(load.D, "drought", "usdm_county_sw.csv")
        self.d = pd.read_csv(p, dtype={"fips": str}) if os.path.exists(p) else None
        if self.d is not None:
            self.di = self.d.set_index(["fips", "year", "month"]).i2
        r = pd.read_csv(os.path.join(load.D, "drought", "usdm_cotton_region.csv"))
        r = r[r.region == "WTX"].copy()
        r["week"] = pd.to_datetime(r.week)
        r["i2"] = r.d2 + r.d3 + r.d4
        self.wtx = r.groupby([r.week.dt.year, r.week.dt.month]).i2.mean()
        f = pd.read_csv(os.path.join(load.D, "fsa", "fsa_cotton_county.csv"), dtype={"fips": str})
        f = f[f.state.str.upper() == "TEXAS"].copy()
        f["rel"] = pd.to_datetime(f.release)
        f["fips"] = f.fips.fillna("").astype(str).str.replace(r"\.0$", "", regex=True).str.zfill(5)
        self.f = f

    def months_known(self, y, D):
        return [m for m in range(3, 11) if pd.Timestamp(y, m, 1) + pd.offsets.MonthEnd(0) <= D]

    def drought(self, fips, y, D):
        ms = self.months_known(y, D)
        def get(m):
            v = self.di.get((fips, y, m)) if self.d is not None else None
            if v is None or not np.isfinite(v):
                v = self.wtx.get((y, m))
            return v
        js = [get(m) for m in ms if 6 <= m <= 8]
        sd = [get(m) for m in ms]
        js = [v for v in js if v is not None]
        sd = [v for v in sd if v is not None]
        return (float(np.mean(js)) if js else np.nan, float(np.mean(sd)) if sd else np.nan)

    def fsa_share(self, fips, y, D):
        x = self.f[(self.f.crop_year == y) & (self.f.fips == fips) & (self.f.rel <= D)]
        if not len(x):
            return np.nan, np.nan
        x = x[x.rel == x.rel.max()]
        t = float(x.planted.sum() + x.failed.sum())
        return (float(x.failed.sum()) / t if t > 0 else np.nan), float((x.rel.max() - pd.Timestamp(y, 8, 1)).days)

    def table(self, m, today):
        rows = []
        cur = self.I.cur
        cnt = self.n.groupby("fips").year.nunique()
        keep = set(cnt[cnt >= 8].index)
        base = self.n[self.n.fips.isin(keep)]
        last = base.sort_values("year").groupby("fips").tail(1).set_index("fips")
        for y in range(2001, cur + 1):
            D = pd.Timestamp(y + (m < 5), m, 1) + pd.offsets.MonthEnd(0)
            if y == cur:
                D = min(D, today)
            ny = base[base.year == y].set_index("fips")
            fips_list = list(ny.index) if y < cur else list(last.index)
            for c in fips_list:
                js, sd = self.drought(c, y, D)
                fs, day = self.fsa_share(c, y, D) if m >= 8 or m < 5 else (np.nan, np.nan)
                prev = base[(base.fips == c) & (base.year < y)].sort_values("year").tail(1)
                plw = float(ny.planted[c]) if y < cur and c in ny.index else (float(prev.planted.iloc[0]) if len(prev) else np.nan)
                rows.append({"year": y, "fips": c, "west": bool(last.west.get(c, False)), "js": js, "sd": sd, "fs": fs, "day": day,
                             "w": plw, "A": float(ny.A[c]) if y < cur and c in ny.index else np.nan})
        return pd.DataFrame(rows)

    def fsa_anom(self, T):
        """county failed share vs the same release day in the 6 nearest seasons (logit gap); 0 where not available"""
        out = np.zeros(len(T))
        paths = {}
        for (c, z), g in self.f.groupby(["fips", "crop_year"]):
            gg = g.groupby("rel")[["failed", "planted"]].sum()
            paths[(c, z)] = ((gg.index - pd.Timestamp(z, 8, 1)).days.values.astype(float), (gg.failed / (gg.failed + gg.planted)).values)
        for i, r in enumerate(T.itertuples()):
            if not np.isfinite(r.fs) or not np.isfinite(r.day):
                continue
            zs = sorted([z for (c, z) in paths if c == r.fips and z != r.year], key=lambda z: (abs(z - r.year), -z))[:6]
            v = [_lg(float(np.interp(r.day, *paths[(r.fips, z)]))) for z in zs]
            if len(v) >= 3:
                out[i] = _lg(r.fs) - float(np.mean(v))
        return out

    def predict(self, m, today, hist, use_fsa=True):
        """Leave-one-season-out county abandonment -> Texas and West Texas planted-weighted abandonment by season."""
        T = self.table(m, today)
        T["fa"] = self.fsa_anom(T) if use_fsa else 0.0
        T["z"] = [(_lg(a) if np.isfinite(a) else np.nan) for a in T.A]
        res = {}
        for y in sorted(T.year.unique()):
            tr = T[(T.year != y) & T.z.notna() & T.year.isin(list(hist) + [z for z in range(2001, 2010)])]
            mu = tr.groupby("fips").agg(zm=("z", "mean"), jm=("js", "mean"), sm=("sd", "mean"))
            trd = tr.join(mu, on="fips").dropna(subset=["zm", "js", "sd"])
            X = np.c_[np.ones(len(trd)), trd.js - trd.jm, trd.sd - trd.sm, trd.fa]
            w = np.sqrt(trd.w.fillna(0).clip(lower=1).values)
            b, *_ = np.linalg.lstsq(X * w[:, None], (trd.z - trd.zm).values * w, rcond=None)
            te = T[T.year == y].join(mu, on="fips").dropna(subset=["zm"])
            js = np.where(te.js.notna(), te.js - te.jm, 0.0)
            sd = np.where(te.sd.notna(), te.sd - te.sm, 0.0)
            zh = te.zm.values + b[0] + b[1] * js + b[2] * sd + b[3] * te.fa.values
            Ah = np.array([_il(z) for z in zh])
            ww = te.w.fillna(0).values
            out = {"A_tx": float(np.sum(ww * Ah) / ww.sum()) if ww.sum() > 0 else np.nan}
            wm = te.west.values
            out["A_wtx"] = float(np.sum((ww * Ah)[wm]) / ww[wm].sum()) if ww[wm].sum() > 0 else np.nan
            res[int(y)] = out
        return res, b
