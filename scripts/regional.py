"""
State-up regional crop build (diagnostic alongside the national chain).

1. State prior, each month: production = state planted (as published by the date) x upland bales per planted acre,
   where log(bales per planted acre) = the state's own normal (other seasons) + pooled slopes on the state's
   cotton-area drought intensity (D2-D4, June -> date), crop condition vs the state's normal and the FSA failed share
   vs the same date in nearby seasons. Coefficients pooled across states, each season left out.
2. States summed to ginning regions; from October each region's prior is merged with its own ginnings reading
   (weights from other seasons' errors at that month, pooled across regions).
3. Regions summed to the US. Outputs: per season x month frame (log US) and the current season's table by region.
"""
import math
import numpy as np
import pandas as pd

import refined as R

STATES = ["TX", "OK", "KS", "NM", "MO", "AR", "TN", "MS", "LA", "GA", "FL", "AL", "NC", "SC", "VA", "AZ", "CA"]
REG_OF = {s: r for r, sts in R.GIN_REGIONS.items() for s in sts}
REG_NAME = {"R_SW": "Southwest (TX, OK, NM, KS)", "R_MSN": "Mid-South north (MO, AR, TN)", "R_SE": "Southeast (GA, FL, AL)",
            "R_DELTA": "Delta (MS, LA)", "R_CAR": "Carolinas (NC, SC, VA)", "R_FW": "Far West (AZ, CA)"}


def _lg(p):
    p = min(max(p, 0.005), 0.95)
    return math.log(p / (1 - p))


def state_rows(I, months, today):
    dr = I.dr.copy()
    dr["i2"] = dr.d2 + dr.d3 + dr.d4
    rows = []
    for y in range(2005, I.cur + 1):
        for m in months:
            if y == I.cur and pd.Timestamp(y + (m < 5), m, 1) > today:
                continue
            D = R.asof(y, m, today if y == I.cur else None)
            end = min(D - pd.Timedelta(days=2), pd.Timestamp(y, 10, 31))
            w = dr[(dr.week >= pd.Timestamp(y, 6, 1)) & (dr.week <= end)]
            di = w.groupby("location").i2.mean()
            c = I.cond[(I.cond.year == y) & (I.cond.week_ending + pd.Timedelta(days=1) <= D)]
            ci = c.sort_values("week_ending").groupby("state").tail(2).groupby("state").ci.mean()
            f = I.fsa[(I.fsa.crop_year == y) & (I.fsa.rel <= D)] if m not in (5, 6, 7) else I.fsa.iloc[0:0]
            fs = {}
            if len(f):
                f = f[f.rel == f.rel.max()]
                g = f.groupby("st")[["failed", "planted"]].sum()
                fs = (g.failed / (g.failed + g.planted)).to_dict()
                fday = float((f.rel.max() - pd.Timestamp(y, 8, 1)).days)
            for s in STATES:
                pl = R.planted_at(I, y, s, D)
                if not pl:
                    continue
                tgt = I.prod.get((y, s)) if y < I.cur else None
                rows.append({"year": y, "m": m, "state": s, "pl": pl, "di": di.get(s, np.nan), "ci": ci.get(s, np.nan),
                             "fs": fs.get(s, np.nan), "fday": fday if len(f) else np.nan,
                             "ly": math.log(tgt / pl) if tgt else np.nan, "prod": tgt})
    return pd.DataFrame(rows)


def fsa_anom(I, s, y, fs, day, pool):
    if not np.isfinite(fs) or not np.isfinite(day):
        return 0.0
    v = []
    for z in sorted([z for z in pool if I.fsa_path(z, s) is not None], key=lambda z: (abs(z - y), -z))[:6]:
        p = I.fsa_path(z, s)
        v.append(_lg(float(np.interp(day, p[0], p[1]))))
    return _lg(fs) - float(np.mean(v)) if len(v) >= 3 else 0.0


def state_priors(I, S, hist):
    """Leave-one-season-out state priors (log production) for every row."""
    S = S.copy()
    S["fa"] = [fsa_anom(I, r.state, int(r.year), r.fs, r.fday, [z for z in hist if z != r.year]) for r in S.itertuples()]
    S["prior"] = np.nan
    for m, Sm in S.groupby("m"):
        for y in sorted(Sm.year.unique()):
            tr = Sm[(Sm.year != y) & Sm.ly.notna()]
            if tr.year.nunique() < 8:
                continue
            # state normals from the training seasons (nearest 10), deviations of the drivers from the state's own mean
            mu = {s: g.iloc[np.argsort(np.abs(g.year.values - y))[:10]] for s, g in tr.groupby("state")}
            def dev(df):
                d = df.copy()
                for c in ("ly", "di", "ci"):
                    d[c + "_d"] = [r[c] - mu[r.state][c].mean() if r.state in mu else np.nan for _, r in d.iterrows()]
                return d
            trd = dev(tr).dropna(subset=["ly_d", "di_d", "ci_d"])
            X = np.c_[trd.di_d.values, trd.ci_d.values, trd.fa.values]
            wts = np.sqrt(trd.pl.values)
            b, *_ = np.linalg.lstsq(X * wts[:, None], trd.ly_d.values * wts, rcond=None)
            te = dev(Sm[Sm.year == y])
            for idx, r in te.iterrows():
                if r.state not in mu:
                    continue
                x = np.array([0 if pd.isna(r.di_d) else r.di_d, 0 if pd.isna(r.ci_d) else r.ci_d, r.fa])
                S.loc[idx, "prior"] = math.log(r.pl) + mu[r.state].ly.mean() + float(b @ x)
    return S


# Southwest options, tested and not kept (no clear gain over the pooled build; left switchable):
SW_MODE = "pooled"     # Southwest prior: "pooled" (state slopes) | "texas" (national chain's Texas abandonment, condition, Palmer)
SW_CLS = False         # merge West/South Texas classing offices into the Southwest after ginnings
SW_OWN_W = False       # Southwest ginnings weight from its own errors (not pooled across regions)


def sw_prior(F, agg, hist):
    """Southwest log(bales per planted acre) ~ Texas abandonment (drought-conditioned, FSA-adjusted, from the national
    acreage step) + Texas condition + West Texas Palmer, per month, each season left out."""
    sw = agg[agg.reg == "R_SW"].merge(F[["year", "m", "ab_hat", "txci", "pdsi"]], on=["year", "m"], how="left")
    sw["lpl"] = np.log(sw.pl)
    out = {}
    cols = ["ab_hat", "txci", "pdsi"]
    for m, g in sw.groupby("m"):
        g = g.dropna(subset=cols)
        for _, r in g.iterrows():
            tr = g[(g.year != r.year) & g.target.notna() & g.year.isin(hist)]
            if len(tr) < 8:
                continue
            X = np.c_[np.ones(len(tr)), tr[cols].values]
            b, *_ = np.linalg.lstsq(X, (tr.target - tr.lpl).values, rcond=None)
            out[(int(r.year), int(m))] = float(r.lpl + b @ np.r_[1, r[cols].values.astype(float)])
    return out


def build(I, F, hist, today):
    """Region and US estimates by season x month: prior (state model), ginning reading, merged."""
    months = sorted(set(F.m), key=lambda m: (m - 5) % 12)
    S = state_priors(I, state_rows(I, months, today), hist)
    S["reg"] = S.state.map(REG_OF)
    agg = S.dropna(subset=["prior"]).groupby(["year", "m", "reg"]).agg(prior=("prior", lambda v: math.log(np.exp(v).sum())),
                                                                       n=("prior", "size")).reset_index()
    tgt = S.groupby(["year", "m", "reg"])["prod"].sum(min_count=1).reset_index()
    agg = agg.merge(tgt, on=["year", "m", "reg"], how="left")
    agg["target"] = np.log(agg["prod"])
    pls = S.groupby(["year", "m", "reg"]).pl.sum().reset_index()
    agg = agg.merge(pls, on=["year", "m", "reg"], how="left")
    if SW_MODE == "texas" and "ab_hat" in F:
        sp = sw_prior(F, agg, hist)
        for idx in agg[agg.reg == "R_SW"].index:
            v = sp.get((int(agg.at[idx, "year"]), int(agg.at[idx, "m"])))
            if v is not None:
                agg.at[idx, "prior"] = v
    # region ginnings readings (log), from the national ginnings step's region parts, bias-corrected per region x month
    Fi = F.set_index(["year", "m"])
    gin = []
    for r in agg.itertuples():
        t = Fi.ginnings_to.get((r.year, r.m)) if (r.year, r.m) in Fi.index else None
        p = I._gin_parts.get((r.year, t)) if t is not None else None
        v = p.get(r.reg) if p else None
        gin.append(math.log(v * 1e6) if v else np.nan)
    agg["gin"] = gin
    agg["gin_to"] = [str(Fi.ginnings_to.get((r.year, r.m))) if (r.year, r.m) in Fi.index else None for r in agg.itertuples()]
    agg.loc[~agg.m.isin([10, 11, 12, 1]), "gin"] = np.nan
    for (m, rg), g in agg.groupby(["m", "reg"]):
        e = (g.gin - g.target).dropna()
        for idx in g.index:
            if pd.notna(agg.at[idx, "gin"]):
                o = e.drop(idx, errors="ignore")
                if len(o) >= 6:
                    agg.at[idx, "gin"] -= float(np.median(o))
    # merge: weight on ginnings from the other seasons' errors at that month, pooled across regions
    agg["merged"] = agg.prior
    for m, g in agg.groupby("m"):
        ok = g.dropna(subset=["gin", "target"])
        for idx in g.index:
            if pd.isna(agg.at[idx, "gin"]):
                continue
            tr = ok[ok.year != agg.at[idx, "year"]]
            if SW_OWN_W and agg.at[idx, "reg"] == "R_SW":
                tr = tr[tr.reg == "R_SW"]
            if tr.year.nunique() < 6:
                continue
            w = R.weight((tr.prior - tr.target).values, (tr.gin - tr.target).values)
            agg.at[idx, "w"] = w
            agg.at[idx, "merged"] = agg.at[idx, "prior"] + w * (agg.at[idx, "gin"] - agg.at[idx, "prior"])
    # Southwest: classing offices (West Texas incl. Dumas, Corpus Christi; Texas by gin state before office data)
    if SW_CLS:
        cl = []
        for r in agg.itertuples():
            t = Fi.classing_to.get((r.year, r.m)) if (r.year, r.m) in Fi.index and r.reg == "R_SW" else None
            p = I._cls_parts.get((r.year, t)) if t is not None else None
            v = (p.get("WTX", 0) + p.get("STX", 0)) if p and ("WTX" in p or "STX" in p) else (p.get("TX") if p else None)
            cl.append(math.log(v * 1e6) if v else np.nan)
        agg["cls"] = cl
        agg.loc[~agg.m.isin([10, 11, 12, 1]), "cls"] = np.nan
        sw = agg[agg.reg == "R_SW"]
        for m, g in sw.groupby("m"):
            e = (g.cls - g.target).dropna()
            for idx in g.index:
                if pd.notna(agg.at[idx, "cls"]):
                    o = e.drop(idx, errors="ignore")
                    if len(o) >= 6:
                        agg.at[idx, "cls"] -= float(np.median(o))
        agg["m0"] = agg.merged
        for m, g in agg[agg.reg == "R_SW"].groupby("m"):
            ok = g.dropna(subset=["cls", "target"])
            for idx in g.index:
                if pd.isna(agg.at[idx, "cls"]):
                    continue
                tr = ok[ok.year != agg.at[idx, "year"]]
                if tr.year.nunique() < 6:
                    continue
                w = R.weight((tr.m0 - tr.target).values, (tr.cls - tr.target).values)
                agg.at[idx, "merged"] = agg.at[idx, "m0"] + w * (agg.at[idx, "cls"] - agg.at[idx, "m0"])
    us = agg.groupby(["year", "m"]).agg(prior=("prior", lambda v: math.log(np.exp(v).sum())),
                                        merged=("merged", lambda v: math.log(np.exp(v).sum())), nreg=("reg", "size")).reset_index()
    us = us[us.nreg == len(R.GIN_REGIONS)].copy()
    us["prior"] -= math.log(1e6)                      # log million bales, as the national chain
    us["merged"] -= math.log(1e6)
    return S, agg, us


def add_usda(us, F, hist):
    """US regional (model-only) + bias-corrected USDA, correlated weight from other seasons (Aug-Jan)."""
    us = us.merge(F[["year", "m", "usda", "target"]], on=["year", "m"], how="left")
    us["combined"] = us.merged
    for m, g in us.groupby("m"):
        ok = g.dropna(subset=["usda", "target"])
        for idx in g.index:
            if pd.isna(us.at[idx, "usda"]):
                continue
            tr = ok[(ok.year != us.at[idx, "year"]) & ok.year.isin(hist)]
            if len(tr) < 6:
                continue
            w = R.weight_corr((tr.merged - tr.target).values, (tr.usda - tr.target).values)
            us.at[idx, "combined"] = us.at[idx, "merged"] + w * (us.at[idx, "usda"] - us.at[idx, "merged"])
    return us


def current_table(agg, us, cur):
    """Current season by region: the latest stage with a new ginnings report (a stale report is not re-weighted)."""
    a = agg[agg.year == cur].copy()
    if not len(a):
        return None
    ms = sorted(a.m.unique(), key=lambda m: (m - 5) % 12)
    m = ms[-1]
    if len(ms) > 1:
        g1, g0 = a[a.m == m].gin_to.iloc[0], a[a.m == ms[-2]].gin_to.iloc[0]
        if g1 == g0 and g1 not in (None, "None", "nan"):
            m = ms[-2]
    x = a[a.m == m]
    f = lambda v: round(float(math.exp(v)) / 1e6, 2) if pd.notna(v) else None
    rows = [{"region": REG_NAME[r.reg], "prior": f(r.prior), "ginnings": f(r.gin), "merged": f(r.merged)} for r in x.itertuples()]
    rows.sort(key=lambda r: -(r["merged"] or 0))
    u = us[(us.year == cur) & (us.m == m)]
    tot = {"region": "United States", "prior": round(float(math.exp(u.prior.iloc[0])), 2) if len(u) else None,
           "ginnings": round(sum(r["ginnings"] for r in rows if r["ginnings"]), 2) if any(r["ginnings"] for r in rows) else None,
           "merged": round(float(math.exp(u.merged.iloc[0])), 2) if len(u) else None}
    return {"month": R.MLAB[int(m)], "rows": rows, "total": tot}
