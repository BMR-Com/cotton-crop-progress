"""
Crop estimate for the dashboard.

Three views of the US upland crop, by state, combined into one estimate:
  1. Conditions + drought → yield and harvested share (pooled across states, history from 2001)
  2. FSA reported acreage → planted and failed acres (scaled to NASS from past releases)
  3. Classing pace → final bales from season-to-date bales classed and each state's normal pace
The state estimates are blended with weights that follow each view's historical error at that
point in the season, then summed to the US.
"""
import math
import numpy as np
import pandas as pd

import load

MIN_YEARS = 6


def _ols(X, y, w):
    W = np.sqrt(w)[:, None]
    beta, *_ = np.linalg.lstsq(X * W, y * W[:, 0], rcond=None)
    return beta


def _week_features(cond, dr, years, wk):
    """Per state-year features using only information available by ISO week `wk`."""
    c = cond[(cond.woy >= 26) & (cond.woy <= wk) & cond.year.isin(years)]
    f = c.groupby(["year", "state"]).agg(ci=("ci", "mean"), pvp=("pvp", "mean"), n=("ci", "size"))
    last = cond[(cond.woy <= wk) & (cond.woy >= wk - 2) & cond.year.isin(years)].sort_values("woy").groupby(["year", "state"]).ci.last()
    f["ci_now"] = last
    d = dr[(dr.woy >= 22) & (dr.woy <= min(wk, 44)) & dr.year.isin(years)].groupby(["year", "state"]).d2.mean()
    f["d2"] = d
    return f[f.n >= 3]


def condition_model(cond, dr, ann, cur, wk):
    yld = load.pick(ann, "upland_yield", final_only=True)
    pl = load.pick(ann, "upland_planted", final_only=True)
    hv = load.pick(ann, "upland_harvested", final_only=True)
    years = sorted(set(cond.year))
    F = _week_features(cond, dr, years, wk)
    F["d2"] = F["d2"].fillna(0.0)
    df = F.join(yld.rename("yield")).join(pl.rename("planted")).join(hv.rename("harv")).reset_index()
    df = df[df.state != "US"]
    # trend yield: average of the state's previous five finals (no look-ahead)
    yl = yld.reset_index().rename(columns={"value": "y"})
    tr = {}
    for s, g in yl[yl.state != "US"].groupby("state"):
        g = g.set_index("year").y.sort_index()
        for y in range(g.index.min() + 3, cur + 1):
            prev = g[(g.index < y) & (g.index >= y - 5)]
            if len(prev) >= 3:
                tr[(y, s)] = prev.mean()
    df["trend"] = [tr.get((y, s)) for y, s in zip(df.year, df.state)]
    df["hr"] = df.harv / df.planted
    df["ci_now"] = df.ci_now.fillna(df.ci)
    hist = df[(df.year < cur) & df["yield"].notna() & df.trend.notna() & df.planted.notna()].copy()
    if hist.year.nunique() < MIN_YEARS:
        return None
    hist["ly"] = np.log(hist["yield"] / hist.trend)
    hist = hist.dropna(subset=["ci", "ci_now", "d2", "pvp", "ly"])

    def fit(h):
        m = h.groupby("state")[["ci", "ci_now", "d2", "pvp", "hr"]].transform("mean")
        X = np.c_[np.ones(len(h)), h.ci_now - m.ci_now, h.pvp - m.pvp, h.d2 - m.d2]
        b_y = _ols(X, h.ly.values, h.planted.values)
        ok = h.hr.notna().values & m.hr.notna().values
        Xa = np.c_[np.ones(ok.sum()), (h.d2 - m.d2)[ok], (h.pvp - m.pvp)[ok]]
        b_a = _ols(Xa, (h.hr - m.hr)[ok].values, h.planted.values[ok])
        return b_y, b_a, h.groupby("state")[["ci", "ci_now", "d2", "pvp", "hr"]].mean()

    def predict(row, b_y, b_a, means):
        if row.state not in means.index:
            return None, None
        m = means.loc[row.state]
        ly = b_y @ np.array([1, row.ci_now - m.ci_now, row.pvp - m.pvp, row.d2 - m.d2])
        hr = m.hr + b_a @ np.array([1, row.d2 - m.d2, row.pvp - m.pvp])
        return float(np.exp(ly)), float(min(max(hr, 0.25), 1.0))

    # leave-one-year-out error (production-weighted), used for blending weights
    errs_y, errs_h, errs_us = [], [], []
    loo_y = {}
    for y in sorted(hist.year.unique()):
        tr_ = hist[hist.year != y]
        te = hist[hist.year == y]
        b_y, b_a, mm = fit(tr_)
        pu = au = 0.0
        for _, row in te.iterrows():
            yr, hr = predict(row, b_y, b_a, mm)
            if yr is None:
                continue
            errs_y.append((math.log(yr) - row.ly, row.planted))
            loo_y[(int(y), row.state)] = row.trend * yr
            if not pd.isna(row.hr):
                errs_h.append((hr - row.hr, row.planted))
                pu += row.planted * hr * row.trend * yr          # predicted production (lb)
                au += row.planted * row.hr * row["yield"]       # actual production (lb)
        if pu and au:
            errs_us.append(math.log(pu / au))
    def wsd(e):
        a = np.array(e)
        return float(np.sqrt(np.average(a[:, 0] ** 2, weights=a[:, 1]))) if len(a) else None
    sd_y, sd_h = wsd(errs_y), wsd(errs_h)
    b_y, b_a, mm = fit(hist)
    now = df[df.year == cur]
    out = {}
    for _, row in now.iterrows():
        if pd.isna(row.trend):
            continue
        yr, hr = predict(row, b_y, b_a, mm)
        if yr is None:
            continue
        out[row.state] = {"yield": row.trend * yr, "yield_trend": row.trend, "yield_ratio": yr, "hr_drought": hr,
                          "ci": row.ci, "ci_now": row.ci_now, "d2": row.d2, "pvp": row.pvp, "hr_avg": mm.loc[row.state].hr}
    sd_us = float(np.sqrt(np.mean(np.square(errs_us)))) if errs_us else None
    return {"states": out, "sd_yield": sd_y, "sd_hr": sd_h, "sd_us": sd_us, "us_errors": [round(e, 4) for e in errs_us], "loo_yield": loo_y,
            "years": [int(hist.year.min()), int(hist.year.max())]}


def fsa_model(ann, cur):
    """FSA reported upland acres → planted (scaled to NASS) and harvested share.

    FSA 'planted' excludes failed acres, so total planted = planted + failed. The scale factor to NASS
    planted and the failed-share → NASS abandonment relation are estimated from past years at the same
    release month."""
    import os
    p = os.path.join(load.D, "fsa", "fsa_cotton_state.csv")
    if not os.path.exists(p):
        return None
    f = pd.read_csv(p)
    f = f[f.type.astype(str).str.upper().str.contains("UPLAND")].copy()
    f["st"] = f.state.astype(str).str.upper().map(load.NAME_STATE)
    f["rm"] = pd.to_datetime(f.release).dt.month
    g = f.groupby(["crop_year", "release", "rm", "st"])[["planted", "failed"]].sum().reset_index()
    irr = f[f.irr == "N"].groupby(["crop_year", "release", "st"])[["planted", "failed"]].sum()
    g["tot"] = g.planted + g.failed
    g["fs"] = g.failed / g.tot
    pl = load.pick(ann, "upland_planted", final_only=True)
    hv = load.pick(ann, "upland_harvested", final_only=True)
    g["npl"] = [pl.get((y, s)) if y < cur else None for y, s in zip(g.crop_year, g.st)]
    g["nhv"] = [hv.get((y, s)) if y < cur else None for y, s in zip(g.crop_year, g.st)]
    g["ratio"] = g.npl / g.tot
    g["ab"] = 1 - g.nhv / g.npl
    hist = g.dropna(subset=["npl", "nhv"])
    med = hist.groupby("st").ratio.median()
    hist = hist[(hist.ratio / hist.st.map(med)).between(0.7, 1.4)]        # drop the odd duplicated release
    now = g[g.crop_year == cur]
    if not len(now):
        return None
    rel = now.release.max()
    rm = int(pd.to_datetime(rel).month)
    now = now[now.release == rel]
    hx = hist[hist.rm == rm] if (hist.rm == rm).sum() >= 30 else hist
    b = np.polyfit(hx.fs, hx.ab, 1, w=np.sqrt(hx.npl))
    resid = (hx.ab - np.polyval(b, hx.fs)).groupby(hx.st).mean()
    # leave-one-year-out error of the harvested-share estimate at this release month
    e = []
    for y in sorted(hx.crop_year.unique()):
        tr, te = hx[hx.crop_year != y], hx[hx.crop_year == y]
        bb = np.polyfit(tr.fs, tr.ab, 1, w=np.sqrt(tr.npl))
        rr = (tr.ab - np.polyval(bb, tr.fs)).groupby(tr.st).mean()
        e += [((np.polyval(bb, r.fs) + 0.8 * rr.get(r.st, 0)) - r.ab, r.npl) for _, r in te.iterrows()]
    e = np.array(e)
    sd = float(np.sqrt(np.average(e[:, 0] ** 2, weights=e[:, 1]))) if len(e) else 0.12
    rmed = hist[hist.rm == rm].groupby("st").ratio.median() if (hist.rm == rm).any() else med
    out = {}
    for _, r in now.iterrows():
        k = rmed.get(r.st, med.get(r.st, 1.02))
        ab = float(np.clip(np.polyval(b, r.fs) + 0.8 * resid.get(r.st, 0), 0, 0.95))
        dry = irr.loc[(cur, rel, r.st)] if (cur, rel, r.st) in irr.index else None
        out[r.st] = {"fsa_planted": r.planted, "fsa_failed": r.failed, "fsa_total": r.tot, "fail_share": r.fs,
                     "planted_adj": r.tot * k, "scale": k, "hr_fsa": 1 - ab,
                     "dry_fail_share": float(dry.failed / (dry.planted + dry.failed)) if dry is not None and (dry.planted + dry.failed) > 0 else None}
    return {"states": out, "release": rel, "sd_hr": sd}


def abandonment_model(cond, dr, ann, fm, cur, wk):
    """Projected FINAL abandonment by state. Failed acres reported to FSA so far understate the final
    figure (more is abandoned/zeroed later), so the projection maps what is known at this point of the
    season — FSA failed share at this release month, D2–D4 drought and poor/very-poor ratings through
    the latest week (drought capped at end-October) — to the final NASS abandonment, using every past
    season at the same release month. State averages are removed so each state is judged vs its norm."""
    import os
    p = os.path.join(load.D, "fsa", "fsa_cotton_state.csv")
    if fm is None or not os.path.exists(p):
        return None
    f = pd.read_csv(p)
    f = f[f.type.astype(str).str.upper().str.contains("UPLAND")].copy()
    f["st"] = f.state.astype(str).str.upper().map(load.NAME_STATE)
    f["rm"] = pd.to_datetime(f.release).dt.month
    rm = int(pd.to_datetime(fm["release"]).month)
    g = f[f.rm == rm].groupby(["crop_year", "st"])[["planted", "failed"]].sum().reset_index()
    g["fs"] = g.failed / (g.planted + g.failed)
    F = _week_features(cond, dr, sorted(set(cond.year)), min(wk, 44)).reset_index().rename(columns={"year": "crop_year", "state": "st"})
    g = g.merge(F[["crop_year", "st", "pvp", "d2"]], on=["crop_year", "st"], how="left")
    g["d2"] = g.d2.fillna(0)
    pl = load.pick(ann, "upland_planted", final_only=True)
    hv = load.pick(ann, "upland_harvested", final_only=True)
    g["npl"] = [pl.get((y, s)) if y < cur else None for y, s in zip(g.crop_year, g.st)]
    g["ab"] = [1 - hv.get((y, s)) / pl.get((y, s)) if y < cur and hv.get((y, s)) and pl.get((y, s)) else None for y, s in zip(g.crop_year, g.st)]
    feats = ["fs", "d2", "pvp"]
    hist = g[(g.crop_year < cur)].dropna(subset=feats + ["ab", "npl"])
    hist = hist[hist.npl > 20000]
    if hist.crop_year.nunique() < 6:
        return None

    def fit(tr):
        m = tr.groupby("st")[feats + ["ab"]].mean()
        X = np.c_[np.ones(len(tr)), tr[feats].values - m.loc[tr.st, feats].values]
        b = _ols(X, (tr.ab.values - m.loc[tr.st, "ab"].values), tr.npl.values)
        return b, m

    def pred(row, b, m, tr):
        base = m.loc[row.st] if row.st in m.index else tr[feats + ["ab"]].mean()
        x = np.r_[1, np.array([row[c] for c in feats], float) - base[feats].values.astype(float)]
        return float(np.clip(base.ab + x @ b, 0, 0.95))

    err, loo = [], {}
    for y in sorted(hist.crop_year.unique()):
        tr, te = hist[hist.crop_year != y], hist[hist.crop_year == y]
        b, m = fit(tr)
        for _, r in te.iterrows():
            pa = pred(r, b, m, tr)
            loo[(int(y), r.st)] = pa
            err.append((pa - r.ab, r.npl))
    e = np.array(err)
    sd = float(np.sqrt(np.average(e[:, 0] ** 2, weights=e[:, 1])))
    b, m = fit(hist)
    out = {}
    for _, r in g[g.crop_year == cur].dropna(subset=["fs"]).iterrows():
        rr = r.copy()
        rr["pvp"] = rr.pvp if not pd.isna(rr.pvp) else hist[hist.st == r.st].pvp.mean()
        out[r.st] = {"ab_final": pred(rr, b, m, hist), "fs_now": r.fs, "ab_avg": float(m.loc[r.st, "ab"]) if r.st in m.index else None}
    # Texas history at this release month for the page: failed share then vs final abandonment
    tx = hist[hist.st == "TX"].sort_values("crop_year")
    hist_tx = [{"year": int(r.crop_year), "fs": r.fs, "d2": r.d2, "pvp": r.pvp, "ab": r.ab} for _, r in tx.iterrows()]
    return {"states": out, "sd": sd, "release_month": rm, "tx_history": hist_tx, "loo_ab": loo}


def _gin_stage(t):
    """Season stage of a report date: early (Aug–Oct), nov, dec, late (Jan onward)."""
    m = pd.Timestamp(t).month
    return "early" if m in (7, 8, 9, 10) else "nov" if m == 11 else "dec" if m == 12 else "late"


# weeks between harvest and ginning used when matching a season's ginning pace to harvest progress
GIN_LAG = {"early": 0, "nov": 1, "dec": 3, "late": 8}
CLS_LAG = {"early": 0, "nov": 1, "dec": 1, "late": 1}


def classing_model(cs, ann, cur, prog=None):
    """Season-to-date upland bales classed by gin state → projected final bales and 480-lb production.

    How much of a crop has been classed by a given week depends on how early the harvest is, so the
    pace is measured against harvest progress (share of the crop classed when the state's harvest
    was at today's %), with the calendar-week pace as a fallback. Past seasons give the normal share
    and its spread; bales are converted to 480-lb production with each state's recent ratio."""
    if cs is None or not len(cs):
        return None
    u = cs[(cs.commodity == "Upland") & (cs.period == "season") & cs.st.notna() & (cs.st != "US")].copy()
    u = u.dropna(subset=["bales"])
    if not len(u):
        return None
    u["swk"] = ((u.week_end - pd.to_datetime(u.crop_year.astype(str) + "-07-31")).dt.days // 7).astype(int)
    fin = u.groupby(["crop_year", "st"]).bales.max()
    last_wk = int(u[u.crop_year == cur].swk.max()) if (u.crop_year == cur).any() else None
    if last_wk is None:
        return None
    prod = load.pick(ann, "upland_prod", final_only=True)
    hv = prog.dropna(subset=["HARVESTED"]) if prog is not None and "HARVESTED" in prog else None

    def harvest_at(s, y, dates):
        if hv is None:
            return None
        h = hv[(hv.state == s) & (hv.year == y)].sort_values("week_ending")
        if len(h) < 3:
            return None
        x0 = h.week_ending.min() - pd.Timedelta(days=14)
        xs = np.r_[0, (h.week_ending - x0).dt.days.values]
        ys = np.r_[0, h.HARVESTED.values]
        return np.interp((pd.to_datetime(dates) - x0).days.values if hasattr(dates, "__len__") else [(dates - x0).days], xs, ys)

    out, curve = {}, {}
    for s, g in u.groupby("st"):
        piv = g.pivot_table(index="swk", columns="crop_year", values="bales", aggfunc="max").sort_index().ffill()
        past = [y for y in piv.columns if y < cur and (y, s) in fin.index and fin[(y, s)] > 0]
        cum = piv[cur].dropna().iloc[-1] if cur in piv and piv[cur].notna().any() else 0.0
        ly = piv.loc[last_wk, cur - 1] if (cur - 1) in piv and last_wk in piv.index else None
        # calendar pace
        fr_t = [piv.loc[last_wk, y] / fin[(y, s)] for y in past if last_wk in piv.index and not pd.isna(piv.loc[last_wk, y])]
        # harvest-progress pace
        now_date = g[g.crop_year == cur].week_end.max()
        lag = pd.Timedelta(days=7 * CLS_LAG[_gin_stage(now_date)])     # bales reach the classing office after the gin
        h_now = harvest_at(s, cur, [now_date - lag])
        fr_h = []
        if h_now is not None and h_now[0] >= 5:
            for y in past:
                gy = g[g.crop_year == y].sort_values("week_end")
                hy = harvest_at(s, y, pd.to_datetime(gy.week_end.values) - lag)
                if hy is None:
                    continue
                f = gy.bales.values / fin[(y, s)]
                hy = np.maximum.accumulate(hy)
                if hy.max() >= h_now[0]:
                    fr_h.append(float(np.interp(h_now[0], hy, f)))
        def stat(fr):
            fr = [x for x in fr if x and x > 0]
            if len(fr) < 4:
                return None, None
            m = float(np.median(fr))
            return m, float(np.std(np.log(np.array(fr) / m)))
        ft, sdt = stat(fr_t)
        fh, sdh = stat(fr_h)
        use = (fh, sdh, "harvest") if fh and (sdt is None or sdh <= sdt) else (ft, sdt, "calendar")
        k = [prod.get((y, s)) / fin[(y, s)] for y in past[-5:] if prod.get((y, s)) and fin[(y, s)] > 1000]
        e = {"cum": cum, "ly_same_week": ly, "ly_final": fin.get((cur - 1, s)), "frac_normal": use[0], "sd_log": use[1],
             "basis": use[2], "harvest_now": (lambda h: float(h[0]) if h is not None else None)(harvest_at(s, cur, [now_date])), "k480": float(np.median(k)) if k else None}
        if use[0] and use[0] >= 0.02 and cum > 0:
            e["final_bales"] = cum / use[0]
            if e["k480"]:
                e["prod"] = e["final_bales"] * e["k480"]
        out[s] = e
        cv = {y: (piv[y] / fin[(y, s)] * 100).dropna() for y in past[-5:]}
        if cv:
            curve[s] = pd.DataFrame(cv).mean(axis=1).round(1)
    return {"states": out, "week": last_wk, "week_end": u[u.crop_year == cur].week_end.max(), "curve": curve}


def pipeline_us_error(cm, am, ann, cur):
    """Leave-one-year-out error of the US crop as this page builds it at the same point of the season:
    FSA-based projected final abandonment × ratings/drought yield, summed over states, vs the final
    NASS crop. Both parts are predicted without the year being tested."""
    if not cm or not am:
        return None, None
    ly, la = cm.get("loo_yield") or {}, am.get("loo_ab") or {}
    pl = load.pick(ann, "upland_planted", final_only=True)
    pr = load.pick(ann, "upland_prod", final_only=True)
    errs = {}
    for y in sorted({k[0] for k in la}):
        if y >= cur:
            continue
        p = a = 0.0
        for (yy, s), ab in la.items():
            if yy != y or (y, s) not in ly or not pl.get((y, s)) or not pr.get((y, s)):
                continue
            p += pl[(y, s)] * (1 - ab) * ly[(y, s)] / 480
            a += pr[(y, s)]
        if p and a:
            errs[y] = math.log(p / a)
    if len(errs) < 6:
        return None, None
    return float(np.sqrt(np.mean(np.square(list(errs.values()))))), {int(k): round(v, 4) for k, v in errs.items()}


def blend(c, g):
    """Inverse-variance blend of the condition estimate and the classing-pace estimate (log space)."""
    if c is None and g is None:
        return None, None
    if g is None or g.get("prod") is None or not g.get("sd_log"):
        return (c["prod"], 0.0) if c else (None, None)
    if c is None or c.get("prod") is None:
        return g["prod"], 1.0
    vc, vg = c["sd_log"] ** 2, max(g["sd_log"], 0.01) ** 2
    w = (1 / vg) / (1 / vg + 1 / vc)
    return math.exp(w * math.log(g["prod"]) + (1 - w) * math.log(c["prod"])), w


def run(cond, prog, dr, cur):
    ann = load.annual()
    res = {}
    wk = int(cond[cond.year == cur].woy.max())
    cm = condition_model(cond, dr, ann, cur, min(wk, 42)) if len(ann) else None
    fm = fsa_model(ann, cur) if len(ann) else None
    am = abandonment_model(cond, dr, ann, fm, cur, wk) if fm else None
    cs = load.classing_summary()
    gm = classing_model(cs, ann, cur, prog) if len(ann) else None
    planted = load.pick(ann, "upland_planted", year=cur) if len(ann) else pd.Series(dtype=float)
    usda_p = load.pick(ann, "upland_prod", year=cur) if len(ann) else pd.Series(dtype=float)
    usda_y = load.pick(ann, "upland_yield", year=cur) if len(ann) else pd.Series(dtype=float)
    usda_h = load.pick(ann, "upland_harvested", year=cur) if len(ann) else pd.Series(dtype=float)
    rows = []
    states = sorted(set(list((cm or {}).get("states", {}).keys()) + list((gm or {}).get("states", {}).keys())))
    for s in states:
        c = (cm or {}).get("states", {}).get(s)
        g = (gm or {}).get("states", {}).get(s)
        nass_pl = planted.get((cur, s))
        fs = (fm or {}).get("states", {}).get(s)
        pl = fs["planted_adj"] if fs else nass_pl
        up, uy = usda_p.get((cur, s)), usda_y.get((cur, s))
        row = {"st": s, "name": load.STATE_NAME.get(s, s), "planted": pl, "planted_nass": nass_pl, "usda_prod": up,
               "usda_yield": uy, "usda_harv": usda_h.get((cur, s)) or (up * 480 / uy if up and uy else None)}
        if fs:
            row.update({"fsa_total": fs["fsa_total"], "fsa_failed": fs["fsa_failed"], "fail_share": fs["fail_share"],
                        "hr_fsa": fs["hr_fsa"]})
        ce = None
        if c and pl:
            hr = c["hr_drought"]
            row["hr_drought"] = hr
            a = (am or {}).get("states", {}).get(s)
            if a:                                    # projected final abandonment: FSA failed so far + drought + ratings
                hr = 1 - a["ab_final"]
                row.update({"ab_final": a["ab_final"], "ab_avg": a["ab_avg"]})
            harv = pl * hr
            prod = harv * c["yield"] / 480
            sd_h = (am or {}).get("sd") or cm["sd_hr"] or 0.05
            sd = math.sqrt((cm["sd_yield"] or 0.1) ** 2 + (sd_h / max(hr, 0.3)) ** 2)
            ce = {"prod": prod, "sd_log": sd}
            row["sd_cond"] = sd
            row.update({"harv_ratio": hr, "harv": harv, "yield_cond": c["yield"], "yield_trend": c["yield_trend"],
                        "prod_cond": prod, "ci": c["ci"], "d2": c["d2"]})
        if g:
            row.update({"classed": g["cum"], "classed_ly": g.get("ly_same_week"), "frac_normal": g.get("frac_normal"),
                        "prod_gin": g.get("prod")})
        p, w = blend(ce, g)
        row.update({"prod": p, "w_gin": w})
        if p and row.get("harv"):
            row["yield_implied"] = p * 480 / row["harv"]
        rows.append(row)
    rows.sort(key=lambda x: -(x.get("prod") or 0))
    tot = lambda k: sum(x.get(k) or 0 for x in rows)
    us = {"prod": tot("prod"), "prod_cond": tot("prod_cond"), "prod_gin_states": tot("prod_gin"), "planted": tot("planted"),
          "harv": tot("harv"), "usda_prod": usda_p.get((cur, "US")), "usda_yield": usda_y.get((cur, "US")),
          "usda_harv": usda_h.get((cur, "US")), "usda_planted": planted.get((cur, "US"))}
    if us["harv"]:
        us["yield"] = us["prod"] * 480 / us["harv"]
    us["planted_nass"] = tot("planted_nass")
    us["fsa_failed"] = tot("fsa_failed")
    us["fsa_total"] = tot("fsa_total")
    if am:
        res["abandonment"] = {"tx_history": am["tx_history"], "release_month": am["release_month"], "sd": am["sd"]}
        txc = (cm or {}).get("states", {}).get("TX") or {}
        us["tx_d2"], us["tx_pvp"] = txc.get("d2"), txc.get("pvp")
    res["estimate"] = {"states": rows, "us": us, "fsa_release": (fm or {}).get("release"),
                       "model": {"years": (cm or {}).get("years"), "sd_yield": (cm or {}).get("sd_yield"), "sd_us": (cm or {}).get("sd_us"),
                                 "week": min(wk, 42)}}
    res["ginnings"] = ginnings_table(cur, prog)
    sd_pipe, pipe_err = pipeline_us_error(cm, am, ann, cur)
    res["estimate"]["model"].update({"sd_us_pipeline": sd_pipe, "us_errors_pipeline": pipe_err})
    res["gin_projection"] = ginning_projection(rows, gm, res["ginnings"], cur, sd_pipe or (cm or {}).get("sd_us"))
    for key, fn in (("classing", classing_section), ("quality", quality_section)):
        try:
            res[key] = fn(cs, cur)
        except Exception as e:                  # keep the rest of the page if a report changes shape
            import traceback; traceback.print_exc()
            print(key, "section failed:", e)
    if gm:
        res["classing_pace"] = {"week": gm["week"], "week_end": gm["week_end"],
                                "curve": {s: [[int(k), float(v)] for k, v in c.items()] for s, c in gm["curve"].items()}}
    return res


def _interp_at(dates, vals, t):
    """Cumulative value at date t by linear interpolation (0 before the first report)."""
    s = sorted(zip(dates, vals))
    if not s:
        return None
    xs = np.array([(d - s[0][0]).days for d, _ in s], float)
    x = (t - s[0][0]).days
    if x < 0:
        return 0.0
    if x > xs[-1]:
        return float(s[-1][1])
    return float(np.interp(x, xs, [v for _, v in s]))


_GRID = 300                     # days from 1 August


def _harvest_daily(prog, s, y):
    """Daily upland harvest % from 1 Aug (cumulative). After NASS stops reporting, the unharvested
    share keeps shrinking at the pace of the last three reported weeks."""
    if prog is None or "HARVESTED" not in prog:
        return None
    h = prog[(prog.state == s) & (prog.year == y)].dropna(subset=["HARVESTED"]).sort_values("week_ending")
    if len(h) < 3:
        return None
    d0 = pd.Timestamp(y, 8, 1)
    xs = list((h.week_ending - d0).dt.days.astype(float)); ys = list(h.HARVESTED.astype(float))
    if ys[0] > 0:
        xs, ys = [xs[0] - 7] + xs, [0.0] + ys
    xs, ys = np.array(xs), np.array(ys)
    days = np.arange(_GRID, dtype=float)
    out = np.interp(days, xs, ys, left=0.0)
    i0 = max(len(ys) - 4, 0)
    h1, h0 = ys[-1], ys[i0]
    wk = max((xs[-1] - xs[i0]) / 7, 1)
    q = ((100 - h1) / max(100 - h0, 1e-6)) ** (1 / wk) if h1 < 100 else 0.0
    q = min(max(q, 0.5), 0.85)
    after = days > xs[-1]
    out[after] = 100 - (100 - h1) * q ** ((days[after] - xs[-1]) / 7)
    return np.maximum.accumulate(out)


def _upland_ginnings(raw):
    """Upland running bales (all − Pima) by year, state and report, with the report's reference date."""
    g = raw[raw.item.isin(["all_rb", "pima_rb", "upland_rb"]) & raw.ref_date.notna()].copy()
    g["period"] = g.period.str.upper().replace({"FIRST OF MAY": "MAY"})
    g["ref_date"] = pd.to_datetime(g.ref_date)
    w = g.pivot_table(index=["year", "state", "period"], columns="item", values="value", aggfunc="max").reset_index()
    alt = w["all_rb"] - (w["pima_rb"].fillna(0) if "pima_rb" in w else 0)
    w["up"] = w["upland_rb"].fillna(alt) if "upland_rb" in w else alt
    rd = g.groupby(["year", "period"]).ref_date.first()
    w["ref_date"] = [rd.get((y, p)) for y, p in zip(w.year, w.period)]
    return w.dropna(subset=["up"])


def _gin_share_daily(w, s, y):
    """Share of the season's final (May) upland ginnings reached on each day from 1 Aug."""
    x = w[(w.year == y) & (w.state == s)]
    f = x[x.period == "MAY"].up
    if not len(f) or f.iloc[0] <= 0:
        return None
    x = x[x.period != "MAY"].sort_values("ref_date")
    d0 = pd.Timestamp(y, 8, 1)
    xs = np.r_[0, (x.ref_date - d0).dt.days.values, (pd.Timestamp(y + 1, 5, 1) - d0).days]
    ys = np.r_[0, x.up.values / f.iloc[0], 1.0]
    return np.maximum.accumulate(np.interp(np.arange(_GRID), xs, ys))


def progress_live(prog, s, y, t, grace=7):
    """True while NASS crop progress still reports harvest for state s at report date t. NASS stops the weekly
    reports at the end of November; after that the harvest curve is only an extrapolation, so ginnings must be
    judged by the calendar (share normally ginned by the date) and against last season, not against harvest."""
    if prog is None or "HARVESTED" not in prog:
        return False
    h = prog[(prog.state == s) & (prog.year == y)].dropna(subset=["HARVESTED"])
    if not len(h):
        return False
    return bool(h.week_ending.max() >= pd.Timestamp(t) - pd.Timedelta(days=grace))


WTX_OFFICES = ("Lubbock", "Lamesa", "Abilene", "Dumas")


def tx_office_share(cur, t, past):
    """Share of the Texas crop normally ginned by t, built office by office: Texas bales split West / South by
    the classing offices' season-to-date totals one week after t (classing trails the gin), each region divided
    by the share it normally has classed by that calendar date: 1 / sum(f_r / s_r)."""
    import os
    p = os.path.join(load.D, "classing", "office.csv")
    if not os.path.exists(p):
        return None
    o = pd.read_csv(p)
    o["d"] = pd.to_datetime(o.report_date)
    o["cy"] = np.where(o.d.dt.month >= 8, o.d.dt.year, o.d.dt.year - 1)
    o = o[o.season > 0]
    o["reg"] = np.where(o.office.isin(WTX_OFFICES), "WTX", np.where(o.office == "Corpus Christi", "STX", None))
    o = o[o.reg.notna()].groupby(["cy", "reg", "d"]).season.sum().reset_index()
    o["season"] = o.groupby(["cy", "reg"]).season.cummax()
    tc = pd.Timestamp(t) + pd.Timedelta(days=7)
    x = o[(o.cy == cur) & (o.d <= tc)]
    if not len(x):
        return None
    d = x.d.max()
    cum = {r: float(x[(x.reg == r) & (x.d == d)].season.max() or 0) for r in ("WTX", "STX")}
    tot = sum(cum.values())
    if tot <= 0:
        return None
    md = (d.month, d.day)
    inv, parts = 0.0, {}
    for r in ("WTX", "STX"):
        sh = []
        for y in past:
            z = o[(o.cy == y) & (o.reg == r)].sort_values("d")
            if not len(z) or z.d.max() < pd.Timestamp(y + 1, 2, 1):
                continue
            dd = pd.Timestamp(y + (1 if md[0] < 8 else 0), *md)
            v = np.interp((dd - pd.Timestamp(y, 8, 1)).days, (z.d - pd.Timestamp(y, 8, 1)).dt.days.values, z.season.values) / z.season.max()
            if v > 0:
                sh.append(float(v))
        if len(sh) < 4:
            return None
        parts[r] = {"classed": cum[r], "share_of_tx": cum[r] / tot, "normal_share": float(np.median(sh))}
        inv += (cum[r] / tot) / float(np.median(sh))
    return {"share": 1 / inv, "parts": parts, "classing_date": str(d.date())}


def gin_pace(w, prog, s, cur, t, past):
    """Share of the final crop normally ginned at this point, for state s on report date t.

    Matched on harvest progress with a lag that lengthens through the season as harvested cotton
    queues for the gins (modules in the field, gin backlog): harvest one week earlier in November,
    three weeks earlier in December (averaged with the share normally ginned by the calendar date),
    eight weeks earlier from January (again averaged with the calendar share). Returns the share,
    its spread across past seasons (log), and the share by calendar date alone."""
    i = (pd.Timestamp(t) - pd.Timestamp(cur, 8, 1)).days
    if i < 0 or i >= _GRID:
        return None
    sc = {y: _gin_share_daily(w, s, y) for y in past}
    sc = {y: v for y, v in sc.items() if v is not None}
    cal = {y: v[i] for y, v in sc.items() if v[i] > 0}
    stage = _gin_stage(t)
    k = GIN_LAG[stage]
    live = stage in ("early", "nov") and progress_live(prog, s, cur, t)   # December on: crop progress has ended
    hc = _harvest_daily(prog, s, cur)
    hv = {}
    if hc is not None and live:
        hk = hc[max(i - 7 * k, 0)]
        if hk >= 3:
            for y, v in sc.items():
                hy = _harvest_daily(prog, s, y)
                if hy is None:
                    continue
                j = int(np.searchsorted(hy, hk))
                if j < _GRID and v[min(j + 7 * k, _GRID - 1)] > 0:
                    hv[y] = v[min(j + 7 * k, _GRID - 1)]
    if len(cal) < 4:
        return None
    if not live:
        per, basis = cal, "calendar"            # crop progress has ended: calendar pace only
    elif len(hv) < 4:
        per, basis = cal, "calendar"
    elif stage in ("dec", "late"):
        per, basis = {y: math.sqrt(hv[y] * cal[y]) for y in hv if y in cal}, "harvest+calendar"
    else:
        per, basis = hv, "harvest"
    v = np.array(list(per.values()))
    m = float(np.median(v))
    cm = float(np.median(list(cal.values())))
    ly = cal.get(cur - 1)
    return {"share": m, "sd_log": float(np.std(np.log(v / m))), "share_cal": cm, "share_ly": ly, "basis": basis, "live": live,
            "harvest_lagged": float(hc[max(i - 7 * k, 0)]) if (hc is not None and live) else None, "lag_weeks": k if live else None, "stage": stage}


def ginnings_table(cur, prog=None):
    import os
    p = os.path.join(load.D, "ginning", "ginnings.csv")
    if not os.path.exists(p):
        return None
    raw = pd.read_csv(p)
    g = raw[(raw.item == "all_rb") & raw.ref_date.notna()].copy()
    g["ref_date"] = pd.to_datetime(g.ref_date)
    fin480 = raw[raw.item == "all_480"].groupby(["year", "state"]).value.max()
    finrb = g.groupby(["year", "state"]).value.max()
    up = _upland_ginnings(raw)
    now = g[g.year == cur]
    if not len(now):
        return None
    last = now[now.state == "US"].sort_values("ref_date").iloc[-1] if (now.state == "US").any() else now.sort_values("ref_date").iloc[-1]
    t, label = last.ref_date, last.period.title()
    past = [y for y in range(max(2014, cur - 12), cur)]
    rows = []
    for s, x in now[now.ref_date == t].groupby("state"):
        v = float(x.value.iloc[0])
        def at(y):
            h = g[(g.year == y) & (g.state == s)]
            if not len(h):
                return None, None
            fin = h[h.period.str.upper().isin(["MAY"])].value.max() if (h.period.str.upper() == "MAY").any() else h.value.max()
            shift = pd.DateOffset(years=cur - y)
            ds = [pd.Timestamp(cur, 8, 1)] + list(h.ref_date + shift)          # nothing ginned before August
            return _interp_at(ds, [0.0] + list(h.value), t), fin
        ly, ly_fin = at(cur - 1)
        exact = bool(((g.year == cur - 1) & (g.state == s) & (g.period == x.period.iloc[0])).any())
        per = x.period.iloc[0]
        norm = []
        for y in range(cur - 6, cur):
            h = g[(g.year == y) & (g.state == s)]
            if (h.period == per).any() and len(h):
                fin = h[h.period.str.upper() == "MAY"].value.max() if (h.period.str.upper() == "MAY").any() else h.value.max()
                if fin:
                    norm.append(float(h[h.period == per].value.iloc[0]) / fin)
        k = [fin480[(y, s)] / finrb[(y, s)] for y in range(cur - 5, cur) if (y, s) in fin480.index and (y, s) in finrb.index and finrb[(y, s)] > 0]
        row = {"st": s, "name": load.STATE_NAME.get(s, s), "cur": v, "ly": ly if exact else None,
               "pct_ly_final": v / ly_fin * 100 if ly_fin else None, "pct_normal": float(np.mean(norm)) * 100 if norm else None}
        nz = [x for x in norm if x > 0]
        k480 = float(np.median(k)) if k else None
        # previous method (kept for comparison for a few weeks): all bales ÷ share normally ginned by the date
        if len(nz) >= 3 and np.mean(nz) >= 0.02 and k480:
            f = float(np.mean(nz))
            row.update({"proj_480_cal": v / f * k480, "sd_log_cal": float(np.std(np.log(np.array(nz) / f)))})
        # current method: upland bales ÷ share normally ginned at this stage of harvest (lagged)
        uc = up[(up.year == cur) & (up.state == s) & (up.ref_date == t)].up
        gp = gin_pace(up, prog, s, cur, t, past) if s != "US" else None
        if gp and len(uc) and k480:
            row.update({"cur_upland": float(uc.iloc[0]), "share_stage": gp["share"], "share_cal": gp["share_cal"],
                        "harvest_lagged": gp["harvest_lagged"], "lag_weeks": gp["lag_weeks"], "stage": gp["stage"], "pace_basis": gp["basis"]})
            if gp["share"] >= 0.03 and gp["live"]:
                row.update({"proj_480": float(uc.iloc[0]) / gp["share"] * k480, "sd_log": gp["sd_log"]})
            elif gp["share"] >= 0.03:
                # crop progress has ended: the crop from the calendar pace and from last season's pace, each read
                # at the last two reports and averaged, so one report held back by weather does not swing it
                ts = sorted(up[(up.year == cur) & (up.state == s) & (up.ref_date <= t)].ref_date.unique())[-2:]
                if len(ts) == 2 and (pd.Timestamp(ts[1]) - pd.Timestamp(ts[0])).days > 20:
                    ts = ts[-1:]                    # no report for the fortnight before: latest only
                vals, ly_vals, cal_vals = [], [], []
                for tt in ts:
                    u_ = up[(up.year == cur) & (up.state == s) & (up.ref_date == tt)].up
                    g_ = gin_pace(up, prog, s, cur, tt, past)
                    if not len(u_) or not g_ or g_["share_cal"] < 0.03:
                        continue
                    pc = float(u_.iloc[0]) / g_["share_cal"] * k480
                    cal_vals.append(pc)
                    if g_.get("share_ly") and g_["share_ly"] >= 0.03:
                        pl = float(u_.iloc[0]) / g_["share_ly"] * k480
                        ly_vals.append(pl)
                        vals.append(math.sqrt(pc * pl))
                    else:
                        vals.append(pc)
                if vals:
                    gm_ = lambda a: float(np.exp(np.mean(np.log(a)))) if a else None
                    # the latest report carries the projection (averaging in the earlier report raised the December
                    # error in the backtest); the two-report average is kept alongside for reference
                    row.update({"proj_480": vals[-1], "proj_avg2": gm_(vals), "proj_cal": cal_vals[-1] if cal_vals else None,
                                "proj_ly": ly_vals[-1] if ly_vals else None, "reports_used": [str(pd.Timestamp(x).date()) for x in ts], "sd_log": gp["sd_log"]})
                    if s == "TX":
                        ox = tx_office_share(cur, t, past)
                        if ox and ox["share"] >= 0.03:
                            po = float(uc.iloc[0]) / ox["share"] * k480
                            row.update({"proj_office": po, "office": ox, "proj_480": math.sqrt(po * row["proj_ly"]) if row.get("proj_ly") else po})
        rows.append(row)
    rows.sort(key=lambda r: (r["st"] != "US", -r["cur"]))
    return {"period_label": f"{label} ({t:%b %d, %Y})", "date": t, "stage": _gin_stage(t), "table": rows}


# ───────────────────────── classing pace & fibre quality ─────────────────────────
def _swk(df, cy_col="crop_year"):
    return ((df.week_end - pd.to_datetime(df[cy_col].astype(str) + "-07-31")).dt.days // 7).astype(int)


def classing_section(cs, cur):
    """Tables and series for the classing-pace section (upland, by gin state)."""
    if cs is None or not len(cs):
        return None
    u = cs[(cs.commodity == "Upland") & cs.st.notna()].copy()
    if not len(u):
        return None
    u["swk"] = _swk(u)
    sea = u[u.period == "season"]
    wkl = u[u.period == "week"]
    if not (sea.crop_year == cur).any():
        return None
    lw = int(sea[sea.crop_year == cur].swk.max())
    week_end = sea[sea.crop_year == cur].week_end.max()
    # state rows + a US total (sum of states when the report has no national row)
    def agg_us(df):
        g = df[df.st != "US"].groupby(["crop_year", "swk"])
        t = g.bales.sum().to_frame()
        for c in ("tenderable_pct", "eligible_pct"):
            t[c] = g.apply(lambda x: np.average(x[c].fillna(0), weights=x.bales.fillna(0)) if x.bales.fillna(0).sum() > 0 and x[c].notna().any() else np.nan)
        t["gins"] = g.gins.sum()
        t = t.reset_index(); t["st"] = "US"
        return t
    if not (sea.st == "US").any():
        sea = pd.concat([sea, agg_us(sea)], ignore_index=True)
    if not (wkl.st == "US").any() and len(wkl):
        wkl = pd.concat([wkl, agg_us(wkl)], ignore_index=True)
    fin = sea.groupby(["crop_year", "st"]).bales.max()
    series, weekly, table = {}, {}, []
    for s, g in sea.groupby("st"):
        piv = g[(g.swk >= 0) & (g.swk <= 48)].pivot_table(index="swk", columns="crop_year", values="bales", aggfunc="max").sort_index()
        d = {}
        if cur in piv:
            d["cur"] = [[int(k), float(v)] for k, v in piv[cur].dropna().items()]
        if cur - 1 in piv:
            d["ly"] = [[int(k), float(v)] for k, v in piv[cur - 1].dropna().items() if k <= 48]
        hist = [y for y in range(cur - 5, cur) if y in piv]
        if hist:
            a = piv[hist].ffill().mean(axis=1).dropna()
            d["avg5"] = [[int(k), round(float(v))] for k, v in a.items() if k <= 48]
        series[s] = d
        w = wkl[(wkl.st == s) & (wkl.swk >= 0) & (wkl.swk <= 48)].pivot_table(index="swk", columns="crop_year", values="bales", aggfunc="max").sort_index() if len(wkl) else pd.DataFrame()
        dw = {}
        if cur in w:
            dw["cur"] = [[int(k), float(v)] for k, v in w[cur].dropna().items()]
        if cur - 1 in w:
            dw["ly"] = [[int(k), float(v)] for k, v in w[cur - 1].dropna().items() if k <= 48]
        hist = [y for y in range(cur - 5, cur) if y in w]
        if hist:
            a = w[hist].mean(axis=1).dropna()
            dw["avg5"] = [[int(k), round(float(v))] for k, v in a.items() if k <= 48]
        weekly[s] = dw
        now = g[(g.crop_year == cur) & (g.swk == lw)]
        if not len(now):
            continue
        now = now.iloc[-1]
        ly_cut = week_end - pd.DateOffset(years=1) + pd.Timedelta(days=3)       # same calendar week last year
        ly = g[(g.crop_year == cur - 1) & (g.week_end <= ly_cut)].sort_values("week_end")
        ly = ly.iloc[-1] if len(ly) else None
        fr = [float(piv.loc[:lw, y].dropna().iloc[-1] / fin[(y, s)]) for y in range(cur - 5, cur)
              if y in piv and piv.loc[:lw, y].notna().any() and fin.get((y, s))]
        wk_now = wkl[(wkl.st == s) & (wkl.crop_year == cur) & (wkl.swk == lw)].bales.sum() if len(wkl) else None
        if pd.isna(now.bales) and (ly is None or pd.isna(ly.bales)):
            continue
        table.append({"st": s, "name": load.STATE_NAME.get(s, s), "bales": now.bales, "bales_ly": ly.bales if ly is not None else None,
                      "week": wk_now, "frac_normal": float(np.mean(fr)) if fr else None,
                      "tender": now.tenderable_pct, "tender_ly": ly.tenderable_pct if ly is not None else None,
                      "elig": now.eligible_pct, "elig_ly": ly.eligible_pct if ly is not None else None, "gins": now.gins})
    table.sort(key=lambda r: (r["st"] != "US", -(r["bales"] or 0)))
    states = [r["st"] for r in table]
    us = next((r for r in table if r["st"] == "US"), None)
    lead = ""
    if us:
        ch = (us["bales"] / us["bales_ly"] - 1) * 100 if us.get("bales_ly") else None
        lead = (f"{us['bales'] / 1e6:.2f}m upland bales classed this season through {week_end:%b %d}"
                + (f", {ch:+.0f}% vs the same week last year" if ch is not None else "")
                + (f"; normally {us['frac_normal'] * 100:.0f}% of the crop is classed by now." if us.get("frac_normal") else "."))
    return {"week": lw, "week_end": week_end, "states": states, "series": series, "weekly": weekly, "table": table, "lead": lead}


COLOR_GROUP = {"11 & 21": "21 & better", "31": "31", "41": "41", "51": "51", "12 & 22": "Light spotted", "32": "Light spotted",
               "42": "Light spotted", "52": "Light spotted", "13 & 23": "Spotted", "33": "Spotted", "43": "Spotted",
               "53": "Spotted", "24 - 54": "Tinged"}
COLOR_ORDER = ["21 & better", "31", "41", "51", "Light spotted", "Spotted", "Tinged"]


def _state_metrics(a, c, s_row):
    """Season-to-date quality metrics for one state at one week (a: attributes rows, c: color rows)."""
    def avg(attr, bucket):
        x = a[(a.attribute == attr) & (a.bucket == bucket)].season_pct
        return float(x.iloc[0]) if len(x) and pd.notna(x.iloc[0]) else None
    def share(attr, buckets):
        x = a[(a.attribute == attr) & a.bucket.isin(buckets)].season_pct
        return float(x.sum()) if len(x) else None
    def strength_share(lo=None, hi=None):
        x = a[(a.attribute == "Strength")].copy()
        x["v"] = pd.to_numeric(x.bucket.str.extract(r"(\d+)")[0], errors="coerce")
        x = x[x.bucket.str.match(r"^\d") & x.v.notna()]
        if lo is not None:
            x = x[x.v >= lo]
        if hi is not None:
            x = x[x.v <= hi]
        return float(x.season_pct.sum()) if len(x) else None
    def staple_share(lo=None, hi=None):
        x = a[(a.attribute == "Staple") & a.bucket.str.match(r"^\d+$")].copy()
        x["v"] = x.bucket.astype(int)
        if lo is not None:
            x = x[x.v >= lo]
        if hi is not None:
            x = x[x.v <= hi]
        return float(x.season_pct.sum()) if len(x) else None
    tot = c[c.leaf.astype(str).str.startswith("Total")]
    grp = tot.assign(g=tot.color.map(COLOR_GROUP)).groupby("g").season_pct.sum() if len(tot) else pd.Series(dtype=float)
    m = {
        "Tenderable, %": (s_row.get("tenderable_pct"), 1, 1),
        "CCC loan-eligible, %": (s_row.get("eligible_pct"), 1, 1),
        "Color 31 & better, %": ((grp.get("21 & better", 0) + grp.get("31", 0)) if len(grp) else None, 1, 1),
        "Spotted / light spotted / tinged, %": ((grp.get("Light spotted", 0) + grp.get("Spotted", 0) + grp.get("Tinged", 0)) if len(grp) else None, 1, -1),
        "Average leaf grade": (avg("Leaf Grade", "Average For All Leaf"), 2, -1),
        "Leaf 5 & higher, %": (share("Leaf Grade", ["5", "6", "7"]), 1, -1),
        "Average staple (32nds)": (avg("Staple", "Average Staple"), 2, 1),
        "Staple 33 & shorter, %": (staple_share(hi=33), 1, -1),
        "Staple 36 & longer, %": (staple_share(lo=36), 1, 1),
        "Average mike": (avg("MIKE", "Average For All MIKE"), 2, 0),
        "Mike 3.4 & below (discount), %": (share("MIKE Range", ["2.4 & Below", "2.5 - 2.6", "2.7 - 2.9", "3.0 - 3.2", "3.3 - 3.4"]), 1, -1),
        "Mike 5.0 & above (discount), %": (share("MIKE Range", ["5.0 - 5.2", "5.3 & Above"]), 1, -1),
        "Average strength (g/tex)": (avg("Strength", "Average For All Strengths"), 1, 1),
        "Strength 26 & below, %": (strength_share(hi=26), 1, -1),
        "Average uniformity": (avg("Uniformity", "Average For All Uniformity"), 1, 1),
        "Extraneous matter, %": (share("Extraneous Matter", list(a[a.attribute == "Extraneous Matter"].bucket.unique())), 1, -1),
    }
    m = {k: ((None if v[0] is None or (isinstance(v[0], float) and math.isnan(v[0])) else v[0]),) + v[1:] for k, v in m.items()}
    colors = [[k, float(grp.get(k, 0))] for k in COLOR_ORDER] if len(grp) else []
    return m, colors


def quality_section(cs, cur):
    a_cur = load.classing_detail("attributes", [cur])
    c_cur = load.classing_detail("colorleaf", [cur])
    if not len(a_cur):
        return None
    a_ly = load.classing_detail("attributes", [cur - 1])
    c_ly = load.classing_detail("colorleaf", [cur - 1])
    wk = a_cur.week_end.max()
    ly_wk = a_ly[a_ly.week_end <= wk - pd.DateOffset(years=1) + pd.Timedelta(days=3)].week_end.max() if len(a_ly) else None
    summ = cs[(cs.commodity == "Upland") & (cs.period == "season")] if cs is not None and len(cs) else pd.DataFrame()

    def srow(st, d):
        x = summ[(summ.st == st) & (summ.week_end == d)] if len(summ) else []
        return x.iloc[0].to_dict() if len(x) else {}

    metrics, colors, weights = {}, {}, {}
    per_state = {}
    for st in sorted(set(a_cur.st.dropna())):
        mc, cc = _state_metrics(a_cur[(a_cur.st == st) & (a_cur.week_end == wk)], c_cur[(c_cur.st == st) & (c_cur.week_end == wk)] if len(c_cur) else c_cur, srow(st, wk))
        ml, cl = ({}, [])
        if ly_wk is not None and pd.notna(ly_wk):
            ml, cl = _state_metrics(a_ly[(a_ly.st == st) & (a_ly.week_end == ly_wk)], c_ly[(c_ly.st == st) & (c_ly.week_end == ly_wk)] if len(c_ly) else c_ly, srow(st, ly_wk))
        per_state[st] = (mc, ml, cc, cl, srow(st, wk).get("bales") or 0, srow(st, ly_wk).get("bales") if ly_wk is not None else 0)

    def pack(mc, ml):
        return [{"label": k, "cur": v[0], "ly": (ml.get(k) or (None,))[0], "dp": v[1], "dir": v[2],
                 "unit": "%" if k.endswith("%") else ""} for k, v in mc.items()]

    # US = bales-weighted average of the gin states
    def wavg(idx, label):
        num = den = 0.0
        for st, t in per_state.items():
            v = t[idx].get(label, (None,))[0]
            w = t[4] if idx == 0 else (t[5] or 0)
            if v is not None and not (isinstance(v, float) and math.isnan(v)) and w and not math.isnan(w):
                num += v * w; den += w
        return num / den if den else None
    any_m = next(iter(per_state.values()))[0] if per_state else {}
    us_c = {k: (wavg(0, k), v[1], v[2]) for k, v in any_m.items()}
    us_l = {k: (wavg(1, k), v[1], v[2]) for k, v in any_m.items()}
    for k, col in (("Tenderable, %", "tenderable_pct"), ("CCC loan-eligible, %", "eligible_pct")):   # national rows from the report
        a1, b1 = srow("US", wk).get(col), srow("US", ly_wk).get(col) if ly_wk is not None else None
        if a1 is not None and not math.isnan(a1):
            us_c[k] = (a1,) + us_c[k][1:]
        if b1 is not None and not math.isnan(b1):
            us_l[k] = (b1,) + us_l[k][1:]
    metrics["US"] = pack(us_c, us_l)
    def wcol(i, wi):
        acc, den = {}, 0.0
        for t in per_state.values():
            w = t[wi] or 0
            if not t[i] or not w or math.isnan(w):
                continue
            den += w
            for k, v in t[i]:
                acc[k] = acc.get(k, 0) + v * w
        return [[k, acc.get(k, 0) / den] for k in COLOR_ORDER] if den else []
    colors["US"] = {"cur": wcol(2, 4), "ly": wcol(3, 5)}
    order = sorted(per_state, key=lambda s: -per_state[s][4])
    for st in order:
        mc, ml, cc, cl, _, _ = per_state[st]
        metrics[st] = pack(mc, ml)
        colors[st] = {"cur": cc, "ly": cl}
    # compact by-state table
    cols = ["Bales classed", "Tenderable %", "Δ vs LY", "31 & better %", "Δ vs LY", "Avg staple", "Δ vs LY", "Avg mike", "Avg strength", "Avg leaf"]
    def cell(v, dp=1, delta=False, good=1):
        if v is None:
            return {"t": None}
        if delta:
            return {"t": f"{v:+.{dp}f}", "c": "up" if v * good > 0 else "down" if v * good < 0 else ""}
        return {"t": f"{v:,.{dp}f}"}
    rows = []
    for st in ["US"] + order:
        m = {r["label"]: r for r in metrics[st]}
        g = lambda k: m.get(k, {}).get("cur")
        dl = lambda k: (m[k]["cur"] - m[k]["ly"]) if k in m and m[k]["cur"] is not None and m[k]["ly"] is not None else None
        b = sum(t[4] for t in per_state.values()) if st == "US" else per_state[st][4]
        rows.append([load.STATE_NAME.get(st, st), cell(b, 0), cell(g("Tenderable, %")), cell(dl("Tenderable, %"), 1, True),
                     cell(g("Color 31 & better, %")), cell(dl("Color 31 & better, %"), 1, True), cell(g("Average staple (32nds)"), 2),
                     cell(dl("Average staple (32nds)"), 2, True), cell(g("Average mike"), 2), cell(g("Average strength (g/tex)"), 1),
                     cell(g("Average leaf grade"), 2)])
    us = {r["label"]: r for r in metrics["US"]}
    def txt(k, unit="%", dp=1):
        r = us.get(k)
        if not r or r["cur"] is None:
            return ""
        return f"{r['cur']:.{dp}f}{unit}" + (f" (last year {r['ly']:.{dp}f}{unit})" if r.get("ly") is not None else "")
    lead = (f"Season to date through {wk:%b %d}, upland, bales-weighted across gin states: tenderable {txt('Tenderable, %')}, "
            f"color 31 & better {txt('Color 31 & better, %')}, average staple {txt('Average staple (32nds)', '', 2)}.")
    return {"week_end": wk, "states": ["US"] + order, "metrics": metrics, "color": colors,
            "by_state": {"cols": cols, "rows": rows}, "lead": lead}



def ginning_projection(rows, gm, gt, cur, sd_us=None):
    """Crop projected from what has been ginned/classed so far.

    For each state: bales classed to date ÷ the share normally classed at today's harvest progress, and
    NASS upland running bales ginned ÷ the share normally ginned at this stage of harvest, matched on
    harvest progress some weeks earlier (see gin_pace), both converted to 480-lb bales. Classing carries
    the pace view through October, classing and ginnings share it in November, ginnings from December. Divided by harvested acres after the
    projected final abandonment this gives the implied yield, shown next to the ratings-based yield.
    States where too little has been ginned keep the ratings × acres estimate."""
    gin = {r["st"]: r for r in (gt or {}).get("table", [])}
    cls = (gm or {}).get("states", {})
    out, tot = [], {"proj": 0.0, "from_gin": 0.0, "from_ratings": 0.0, "harv": 0.0, "usda": 0.0, "proj_old": 0.0,
                    "gin_pace": 0.0, "gin_pace_old": 0.0}
    for r in rows:
        s = r["st"]
        c, n = cls.get(s) or {}, gin.get(s) or {}
        stage = (gt or {}).get("stage", "dec")
        cls_e = gin_e = None
        # a projection from a small share of the crop is unstable: require 10% normally done, and widen the
        # error band while most of the crop is still to come
        if c.get("prod") and c.get("sd_log") is not None and (c.get("frac_normal") or 0) >= 0.10:
            cls_e = (c["prod"], max(c["sd_log"], 0.35 * (1 - c["frac_normal"]), 0.03))
        fsh = n.get("share_stage") or 0
        if n.get("proj_480") and n.get("sd_log") is not None and fsh >= 0.10:
            gin_e = (n["proj_480"], max(n["sd_log"], 0.35 * (1 - fsh), 0.03))
        # which source carries the pace view depends on the stage of the season: classing through
        # October, classing and ginnings equally in November, NASS ginnings from December
        wcls = {"early": 1.0, "nov": 0.5}.get(stage, 0.0)
        if cls_e and gin_e:
            gin_only = math.exp(wcls * math.log(cls_e[0]) + (1 - wcls) * math.log(gin_e[0]))
            sd_g = math.sqrt((wcls * cls_e[1]) ** 2 + ((1 - wcls) * gin_e[1]) ** 2) if 0 < wcls < 1 else (cls_e[1] if wcls == 1 else gin_e[1])
        elif cls_e or gin_e:
            gin_only, sd_g = cls_e or gin_e
        else:
            gin_only = None
        # previous method, kept alongside for comparison: inverse-variance blend of classing and calendar ginning pace
        est_old = [cls_e] if cls_e else []
        fo = (n.get("pct_normal") or 0) / 100
        if n.get("proj_480_cal") and n.get("sd_log_cal") is not None and fo >= 0.10:
            est_old.append((n["proj_480_cal"], max(n["sd_log_cal"], 0.35 * (1 - fo), 0.03)))
        gin_old = sd_old = None
        if est_old:
            wo = [1 / sd ** 2 for _, sd in est_old]
            gin_old = math.exp(sum(wi * math.log(p) for wi, (p, _) in zip(wo, est_old)) / sum(wo))
            sd_old = (1 / sum(wo)) ** 0.5
        prior = r.get("prod_cond")
        sd_c = (r.get("sd_cond") or 0.15)
        sd_post = sd_c
        gin_alone = n.get("pace_basis") == "calendar" and stage in ("dec", "late") and fsh >= 0.25
        if gin_only and gin_alone:
            # crop progress has ended and most of the crop is ginned: the ginning pace (calendar and last
            # season) is the projection; ratings stopped in the autumn and no longer add information
            proj, basis, wg = gin_only, "ginning pace (calendar and last season)", 1.0
            sd_post = sd_g
        elif gin_only and prior:
            wg = (1 / sd_g ** 2) / (1 / sd_g ** 2 + 1 / sd_c ** 2)
            sd_post = (1 / sd_g ** 2 + 1 / sd_c ** 2) ** -0.5
            proj, basis = math.exp(wg * math.log(gin_only) + (1 - wg) * math.log(prior)), "ginning + ratings"
        elif gin_only:
            proj, basis, wg = gin_only, "ginning", 1.0
            sd_post = sd_g
        else:
            proj, basis, wg = prior, "ratings", 0.0
        if proj is None:
            continue
        proj_old = prior
        if gin_old and prior:
            wo_ = (1 / sd_old ** 2) / (1 / sd_old ** 2 + 1 / sd_c ** 2)
            proj_old = math.exp(wo_ * math.log(gin_old) + (1 - wo_) * math.log(prior))
        elif gin_old:
            proj_old = gin_old
        harv = r.get("harv")
        o = {"st": s, "name": r["name"], "harvest_pct": c.get("harvest_now"), "classed": c.get("cum"), "classed_share": c.get("frac_normal"),
             "ginned_rb": n.get("cur_upland", n.get("cur")), "ginned_share": n.get("share_stage"),
             "ginned_share_calendar": (n.get("pct_normal") or 0) / 100 if n.get("pct_normal") is not None else None,
             "harvest_lagged": n.get("harvest_lagged"), "gin_lag_weeks": n.get("lag_weeks"),
             "proj_ginnings_calendar_old": n.get("proj_480_cal"), "gin_only_old": gin_old, "proj_old": proj_old,
             "proj_classing": c.get("prod"), "proj_ginnings": n.get("proj_480"), "gin_only": gin_only, "w_gin": wg,
             "pace_basis": n.get("pace_basis"), "proj_cal": n.get("proj_cal"), "proj_ly": n.get("proj_ly"), "reports_used": n.get("reports_used"),
             "proj_avg2": n.get("proj_avg2"), "proj_office": n.get("proj_office"), "office": n.get("office"),
             "proj": proj, "basis": basis, "sd_log": sd_post, "sd_ratings": sd_c, "prior": prior,
             "harv": harv, "ab_final": r.get("ab_final"), "yield_implied": proj * 480 / harv if harv else None,
             "yield_ratings": r.get("yield_cond"), "usda_prod": r.get("usda_prod"), "usda_yield": r.get("usda_yield")}
        out.append(o)
        tot["proj"] += proj
        tot["proj_old"] += proj_old or proj
        tot["gin_pace"] += gin_only or proj
        tot["gin_pace_old"] += gin_old or proj
        tot["from_gin"] += proj * wg
        tot["from_ratings"] += proj * (1 - wg)
        tot["harv"] += harv or 0
        tot["usda"] += r.get("usda_prod") or 0
    out.sort(key=lambda x: -x["proj"])
    tot["yield"] = tot["proj"] * 480 / tot["harv"] if tot["harv"] else None
    # US error band. State errors are not independent (one weather year hits several states), so the
    # independent-state sum is scaled to the leave-one-year-out US error of the ratings model; ginning
    # evidence then shrinks each state's share of it.
    ind_post = math.sqrt(sum((o["proj"] * o["sd_log"]) ** 2 for o in out))
    ind_rat = math.sqrt(sum(((o["prior"] or o["proj"]) * o["sd_ratings"]) ** 2 for o in out))
    pri = sum((o["prior"] or o["proj"]) for o in out)
    if sd_us and ind_rat and tot["proj"]:
        k = sd_us * pri / ind_rat
        sd = k * ind_post / tot["proj"]
    else:
        k, sd = None, ind_post / tot["proj"] if tot["proj"] else None
    if sd:
        tot.update({"sd_log": sd, "lo": tot["proj"] * math.exp(-sd), "hi": tot["proj"] * math.exp(sd),
                    "sd_ratings_us": sd_us, "corr_scale": k})
    return {"states": out, "us": tot, "nass_date": (gt or {}).get("date"), "classing_week": (gm or {}).get("week_end"),
            "stage": (gt or {}).get("stage")}


def drought_regressions(dr, ann, cur):
    """USDM drought on COTTON acreage (USDA/NDMC Ag in Drought) vs final abandonment, for the Production model tab.

    Texas regressions use the share of Texas cotton area in drought; US regressions the share of US cotton
    area. For every drought week of the current season (March through the end of October; after that the
    end-October reading, which is what decides abandonment, stands), past seasons' final abandonment is
    regressed on the same week's reading (WK) and on the season-to-date average (CU). Falls back to
    whole-state Texas drought if the cotton-area file is missing."""
    from math import erf, sqrt
    import os
    VARS = ["D1-D4", "D2-D4", "D3-D4", "D4"]
    p = os.path.join(load.D, "drought", "cotton_area_drought.csv")
    frames = {}
    if os.path.exists(p):
        a = pd.read_csv(p).rename(columns={"d1": "D1-D4", "d2": "D2-D4", "d3": "D3-D4", "d4": "D4"})
        for loc in ("TX", "US"):
            frames[loc] = a[a.location == loc].copy()
        source = "cotton area (Ag in Drought)"
    else:
        src = os.path.join(os.environ.get("DROUGHT_LOCAL", ""), "data/state/TX.csv")
        f = pd.read_csv(src) if os.environ.get("DROUGHT_LOCAL") else pd.read_csv("https://raw.githubusercontent.com/BMR-Com/drought-monitor/main/data/state/TX.csv")
        f = f.rename(columns={"Week": "week"})
        frames = {"TX": f, "US": f}
        source = "Texas state area"
    for k, f in frames.items():
        f["week"] = pd.to_datetime(f.week)
        f["year"] = f.week.dt.year
        f["woy"] = f.week.dt.isocalendar().week.astype(int)
        frames[k] = f.sort_values("week")
    pl = load.pick(ann, "upland_planted", final_only=True)
    hv = load.pick(ann, "upland_harvested", final_only=True)
    ab = {}
    for (y, s), v in pl.items():
        if y < cur and s in ("TX", "US") and hv.get((y, s)):
            ab[(y, s)] = 1 - hv[(y, s)] / v

    def tcdf(t, df):
        z = abs(t) * (1 - 1 / (4 * df)) / sqrt(1 + t * t / (2 * df))
        return 2 * (1 - 0.5 * (1 + erf(z / sqrt(2))))

    def reg(xs, ys, yrs, x0):
        x, y = np.array(xs, float), np.array(ys, float)
        n = len(x)
        if n < 8 or np.ptp(x) == 0:
            return None
        b, a_ = np.polyfit(x, y, 1)
        res = y - (a_ + b * x)
        s2 = (res ** 2).sum() / (n - 2)
        sxx = ((x - x.mean()) ** 2).sum()
        r2 = 1 - (res ** 2).sum() / ((y - y.mean()) ** 2).sum()
        se_b = sqrt(s2 / sxx)
        pt = a_ + b * x0
        se_p = sqrt(s2 * (1 + 1 / n + (x0 - x.mean()) ** 2 / sxx))
        return {"r2": round(float(r2), 4), "pvalue": round(float(tcdf(b / se_b, n - 2)), 4), "point": round(float(pt), 4),
                "lo": round(float(pt - 2.05 * se_p), 4), "hi": round(float(pt + 2.05 * se_p), 4), "curr_x": round(float(x0), 2),
                "scatter_x": [round(float(v), 2) for v in x], "scatter_y": [round(float(v), 4) for v in y], "scatter_years": [int(v) for v in yrs],
                "reg_x": [round(float(x.min()), 2), round(float(x.max()), 2)], "reg_y": [round(float(a_ + b * x.min()), 4), round(float(a_ + b * x.max()), 4)]}

    out = {"WK": [], "CU": [], "WK_US": [], "CU_US": [], "source": source}
    oct_end = pd.Timestamp(cur, 10, 31)
    for region, suffix in (("TX", ""), ("US", "_US")):
        f = frames[region]
        cw = f[(f.year == cur) & (f.week.dt.month >= 3) & (f.week <= oct_end)]
        years = sorted({y for y, s in ab if s == region and y in set(f.year)})
        for _, wrow in cw.iterrows():
            w = int(wrow.woy)
            label = f"{wrow.week:%b} W{(wrow.week.day - 1) // 7 + 1}"
            for kind in ("WK", "CU"):
                ent = {"label": label, "date": wrow.week.strftime("%Y-%m-%d"), "vars": {}}
                for v in VARS:
                    xs, ys, yrs = [], [], []
                    for y in years:
                        h = f[f.year == y]
                        x = h[h.woy == w][v] if kind == "WK" else h[(h.week.dt.month >= 3) & (h.woy <= w)][v]
                        if len(x) and x.notna().any():
                            xs.append(float(x.dropna().iloc[-1] if kind == "WK" else x.mean())); ys.append(ab[(y, region)]); yrs.append(y)
                    cur_x = wrow[v] if kind == "WK" else f[(f.year == cur) & (f.week.dt.month >= 3) & (f.week <= wrow.week)][v].mean()
                    ent["vars"][v] = reg(xs, ys, yrs, float(cur_x)) if pd.notna(cur_x) else None
                if all(ent["vars"].values()):
                    out[kind + suffix].append(ent)
    return out
