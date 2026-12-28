# How much of the crop is still to be ginned after the latest ginnings report, and the most that could still come.
# Reads data/ginning, data/classing, data/drought and the crop-progress files; writes docs/data/gin_left.json.
# Runs from mid-December to mid-January (reports for 15 Dec, 1 Jan and 15 Jan); outside that window the last file stays.
import glob, json, os
import numpy as np, pandas as pd, requests

D = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data")
OUT = os.path.join(D, "..", "docs", "data", "gin_left.json")
PAIR = {"MID DEC": ("FIRST OF DEC", "12-15"), "FIRST OF JAN": ("MID DEC", "01-01"), "MID JAN": ("FIRST OF JAN", "01-15")}
REG = ["TX", "GA", "OTH"]
NAME = {"TX": "Texas", "GA": "Georgia", "OTH": "All other states"}
DRY, EARLY = 25, 55   # Texas: % of cotton area in D2 or worse, June to October; % harvested by mid-November
r = lambda v, n=1: None if v is None or not np.isfinite(v) else round(float(v), n)


def load():
    a = pd.concat([pd.read_csv(f"{D}/ginning/{f}")[["year", "state", "item", "period", "value"]] for f in ("ginnings_esmis.csv", "ginnings.csv")])
    a = a[a.item == "all_rb"].drop_duplicates(["year", "state", "period"], keep="last")
    P = a.pivot_table(index=["state", "year"], columns="period", values="value") / 1e3
    F = P[[c for c in ("MAY", "FIRST OF MAY", "FIRST OF MAR", "FIRST OF FEB") if c in P]].bfill(axis=1).iloc[:, 0]
    an = pd.read_csv(f"{D}/ginning/annual.csv"); an = an[an.period == "YEAR"].pivot_table(index=["state", "year"], columns="item", values="value")
    C = pd.concat([pd.read_csv(f, low_memory=False) for f in glob.glob(f"{D}/cotton_20*.csv")])
    C = C[(C.statisticcat_desc == "PROGRESS") & (C.unit_desc == "PCT HARVESTED")].copy()
    C["d"] = pd.to_datetime(C.week_ending); C["v"] = pd.to_numeric(C.Value, errors="coerce")
    dr = pd.read_csv(f"{D}/drought/cotton_area_drought.csv", parse_dates=["week"])
    return P, F, an, C, dr


def main():
    P, F, an, C, dr = load()
    cur = int(P.loc["US"].index.max())
    have = [k for k in PAIR if k in P and np.isfinite(P.loc[("US", cur)].get(k, np.nan))]
    if not have:
        return print("gin_left: outside the window")
    per = have[-1]; before, md = PAIR[per]

    def harv(s, y, m="11-15"):
        t = pd.Timestamp(f"{y}-{m}"); q = C[(C.state_alpha == s) & (C.year == y) & ((C.d - t).abs().dt.days <= 4)].sort_values("d")
        return float(q.v.iloc[-1]) if len(q) else np.nan

    def drought(y):
        q = dr[(dr.location == "TX") & (dr.week >= f"{y}-06-01") & (dr.week <= f"{y}-10-31")]
        return float(q.d2.mean()) if len(q) else np.nan

    def fin(s, y):
        v = F.get((s, y), np.nan)
        if y <= 2013 and ("all_prod" in an) and np.isfinite(an.all_prod.get((s, y), np.nan)):   # early files stop at 1 February
            v = max(v, an.all_prod[(s, y)] / 1e3 * 480 / 488)
        return v
    rows = []
    for y in range(2008, cur + 1):
        e = {"y": y, "h": harv("TX", y), "hus": harv("US", y), "d": drought(y),
             "ab": 100 * (1 - an.upland_harvested.get(("TX", y), np.nan) / an.upland_planted.get(("TX", y), np.nan))}
        for s in ("US", "TX", "GA"):
            if (s, y) not in P.index: continue
            p = P.loc[(s, y)]; e[s] = {"now": p[per], "step": p[per] - p[before], "fin": fin(s, y) if y < cur else np.nan}
        if not all(s in e and np.isfinite(e[s]["step"]) for s in ("US", "TX", "GA")): continue
        e["OTH"] = {k: e["US"][k] - e["TX"][k] - e["GA"][k] for k in ("now", "step", "fin")}
        for s in ("US", *REG): e[s]["left"] = e[s]["fin"] - e[s]["now"]; e[s]["rat"] = e[s]["left"] / e[s]["step"]
        rows.append(e)
    now = rows[-1]; past = rows[:-1]; assert now["y"] == cur

    def pred(train, x):   # expected ratio by region: Texas from harvest progress and drought, others the typical ratio
        t = [q for q in train if np.isfinite(q["h"]) and np.isfinite(q["d"])]; o = {}
        A = np.array([[1, q["h"], q["d"]] for q in t]); b = np.linalg.lstsq(A, np.log([max(q["TX"]["rat"], .05) for q in t]), rcond=None)[0]
        med = float(np.exp(np.mean([np.log(max(q["TX"]["rat"], .05)) for q in train])))
        o["TX"] = float(np.exp(b @ [1, x["h"], x["d"]])) if np.isfinite(x["h"]) else med
        for s in ("GA", "OTH"): o[s] = float(np.exp(np.mean([np.log(max(q[s]["rat"], .05)) for q in train])))
        return o
    tot = lambda x, k: sum(x[s]["now"] + k[s] * x[s]["step"] for s in REG)
    err = np.array([tot(q, pred([z for z in past if z["y"] != q["y"]], q)) / q["US"]["fin"] - 1 for q in past])
    base = pred(past, now)
    dry = [q for q in past if q["d"] >= DRY and q["h"] >= EARLY]
    hi = {"TX": max(q["TX"]["rat"] for q in dry), **{s: float(np.percentile([q[s]["rat"] for q in past], 90)) for s in ("GA", "OTH")}}
    lo = {"TX": min(q["TX"]["rat"] for q in dry), **{s: float(np.percentile([q[s]["rat"] for q in past], 10)) for s in ("GA", "OTH")}}
    ly = {s: past[-1][s]["rat"] for s in REG}
    rec = {s: max(q[s]["rat"] for q in past) for s in REG}; recy = {s: max(past, key=lambda q: q[s]["rat"])["y"] for s in REG}
    conv = np.median([an.all_prod[("US", q["y"])] / 1e3 / q["US"]["fin"] for q in past if q["y"] >= cur - 5])   # running to 480-lb bales
    usda = an.all_prod.get(("US", cur), np.nan) / 1e3; need = usda / conv - now["US"]["now"]
    pima = an.pima_prod.get(("US", cur), 0) / 1e3 if "pima_prod" in an else 0
    sc = []
    for k, lab, m in (("lo", "Weak finish", lo), ("base", "Most likely", base), ("hi", "Most for a dry, early season", hi), ("ly", f"Repeat of {past[-1]['y']}", ly), ("rec", "Every region repeats its record", rec)):
        L = {s: m[s] * now[s]["step"] for s in REG}
        sc.append({"k": k, "name": lab, **{s: r(L[s], 0) for s in REG}, "left": r(sum(L.values()), 0), "rb": r(tot(now, m), 0), "crop": r(tot(now, m) * conv / 1e3, 2), "tx_crop": r((now["TX"]["now"] + L["TX"]) * conv / 1e3, 2)})

    # Texas acreage check: yield each crop would need at different abandonment
    pl = an.upland_planted.get(("TX", cur), np.nan); uh = an.upland_harvested.get(("TX", cur), np.nan)
    R = json.load(open(f"{D}/refined/weekly_projection.json")) if os.path.exists(f"{D}/refined/weekly_projection.json") else {}
    abu = 1 - uh / pl; abm = ((R.get("conditional") or {}).get("tx_abandonment") or {}).get("central")
    acre = [{"name": n, "ab": r(100 * a, 0), "harv": r(pl * (1 - a) / 1e6, 2), "y": {s["k"]: r(s["tx_crop"] * 1e6 * 480 / (pl * (1 - a)), 0) for s in sc}} for n, a in (("USDA", abu), ("Our model", abm)) if a and np.isfinite(a)]

    # classing after Christmas (bales classed after the report nearest 25 December)
    o = pd.read_csv(f"{D}/classing/office.csv", parse_dates=["report_date"]); W = {"Lubbock", "Lamesa", "Abilene"}; X = []; cw = None
    for y in range(2009, cur + 1):
        g = o[o.crop_year == y]; w = g.groupby("report_date").season.sum(); t = pd.Timestamp(y, 12, 26)
        if y == cur:
            wt = g[g.office.isin(W)].groupby("report_date").season.sum(); cw = {"to": str((w.index[-1] - pd.Timedelta(days=1)).date()), "all": float(w.iloc[-1]), "wtx": float(wt.iloc[-1])}; continue
        i = [d for d in w.index if abs((d - t).days) <= 5 and w[d] > 0]
        f = P.loc["US"].index
        if not i or w.index[-1] < pd.Timestamp(y + 1, 2, 15): continue
        i = min(i, key=lambda d: abs((d - t).days)); up = max(w.max(), 0); lat = g[g.report_date > i].groupby("report_date").week.sum()
        X.append({"y": y, "by": r(w[i] / 1e3, 0), "left": r((up - w[i]) / 1e3, 0), "share": r(100 * (1 - w[i] / up), 1), "peak": r(lat.max() / 1e3, 0)})
    try:   # daily classing after the last weekly report, from the softs desk
        J = requests.get("https://raw.githubusercontent.com/BMR-Com/Brazil--trade/main/data/cotton_review/classing_daily.json", timeout=30).json()["days"]
        for k in sorted(J):
            if k > cw["to"] and "office" in J[k]:
                q = J[k]["office"]; v = (q.get("United States") or {}).get("bales")
                if v: cw["all"] += v; cw["wtx"] += sum((q.get(s) or {}).get("bales") or 0 for s in W); cw["last"] = k
    except Exception as e:
        print("daily classing not read:", str(e)[:80])
    cw["to"] = cw.pop("last", cw["to"]); cw["need"] = r((usda - pima) / conv - cw["all"] / 1e3, 0); cw["all"] = r(cw["all"] / 1e3, 0); cw["wtx"] = r(cw["wtx"] / 1e3, 0)

    def grp(q): return ("Dry" if q["d"] >= DRY else "Not dry") + ("" if not np.isfinite(q["h"]) else ", early harvest" if q["h"] >= EARLY else ", late harvest")
    G = {}
    for q in past:
        if np.isfinite(q["h"]): G.setdefault(grp(q), []).append(q)
    groups = [{"name": k, "years": [q["y"] for q in v], "n": len(v), "tx_rat": r(np.median([q["TX"]["rat"] for q in v]), 2), "tx_share": r(np.median([100 * q["TX"]["left"] / q["TX"]["fin"] for q in v]), 0), "us_left": r(np.median([q["US"]["left"] for q in v]), 0)} for k, v in sorted(G.items())]
    ref = f"{cur if md.startswith('12') else cur + 1}-{md}"
    out = {"crop_year": cur, "ref": ref, "conv": r(conv, 4), "usda": r(usda / 1e3 + 1e-6, 2), "need": r(need, 0), "need_rat": r(need / now["US"]["step"], 2),
           "met": [q["y"] for q in past if q["US"]["rat"] >= need / now["US"]["step"]], "n": len(past),
           "now": {s: {"now": r(now[s]["now"], 0), "step": r(now[s]["step"], 0)} for s in ("US", *REG)}, "tx_h": r(now["h"], 0), "tx_d": r(now["d"], 0), "us_h": r(now["hus"], 0),
           "scen": sc, "rec_year": recy, "names": NAME, "tx_need": r(need - sum(hi[s] * now[s]["step"] for s in ("GA", "OTH")), 0), "tx_hi": r(hi["TX"] * now["TX"]["step"], 0),
           "err": {"med": r(100 * np.median(abs(err))), "lo": r(100 * err.min()), "hi": r(100 * err.max()), "over": int((err > 0).sum()), "under": int((err < 0).sum())},
           "hist": [{"y": q["y"], "h": r(q["h"], 0), "d": r(q["d"], 0), "ab": r(q["ab"], 0), "now": r(q["US"]["now"], 0), "left": r(q["US"]["left"], 0), "share": r(100 * q["US"]["left"] / q["US"]["fin"], 0), "rat": r(q["US"]["rat"], 2),
                     "tx_left": r(q["TX"]["left"], 0), "tx_rat": r(q["TX"]["rat"], 2), "grp": grp(q)} for q in rows], "groups": groups, "acre": acre, "class": X, "class_now": cw}
    json.dump(out, open(OUT, "w"), separators=(",", ":"), default=float)
    print(json.dumps({k: out[k] for k in ("need", "need_rat", "met", "scen", "err", "groups", "acre", "class", "class_now", "tx_need", "tx_hi", "conv", "rec_year")}, indent=0)[:6000])


if __name__ == "__main__":
    main()
