#!/usr/bin/env python3
"""Out-of-sample backtest of the page's previous headline crop (build.headline_crop), for the head-to-head
with the refined estimate. Rebuilt in upland terms at each month end from August:
  USDA US upland forecast - USDA Texas upland forecast + average(Texas drought model, Texas ratings model)
  drought: Texas abandonment ~ share of Texas cotton area in D2-D4 (Mar -> date, capped end-October),
           x USDA's Texas yield at that month x Texas planted
  ratings: Texas lb per planted acre ~ Texas condition index (latest two weeks)
Both regressions leave the season out. Texas planted is the final figure (slightly flatters this model).
May-July cannot be rebuilt: USDA publishes no state forecasts before August.
Writes .cache/refined/headline_bt.pkl (private)."""
import math, os, sys
import numpy as np
import pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import load, refined                                 # noqa: E402

PER = {8: "AUG", 9: "SEP", 10: "OCT", 11: "NOV", 12: "DEC", 1: "JAN"}


def main():
    ann = load.annual()
    cond, _ = load.nass_weekly()
    dr = pd.read_csv(os.path.join(load.D, "drought", "cotton_area_drought.csv"))
    dr["week"] = pd.to_datetime(dr.week)
    pl = load.pick(ann, "upland_planted", final_only=True)
    hv = load.pick(ann, "upland_harvested", final_only=True)
    pr = load.pick(ann, "upland_prod", final_only=True)
    cur = int(cond.year.max())

    def usda(y, item, st, m):
        order = [PER[k] for k in (8, 9, 10, 11, 12, 1)]
        upto = order[: order.index(PER[m]) + 1]
        x = ann[(ann.year == y) & (ann.state == st) & (ann.item == item)]
        for p in reversed(upto):
            v = x[x.period == f"YEAR - {p} FORECAST"].value
            if len(v):
                return float(v.iloc[-1])
        return None
    rows = []
    for y in range(2010, cur):
        for m in PER:
            D = refined.asof(y, m)
            end = min(D - pd.Timedelta(days=2), pd.Timestamp(y, 10, 31))
            d = dr[(dr.location == "TX") & (dr.week >= pd.Timestamp(y, 3, 1)) & (dr.week <= end)].d2.mean()
            c = cond[(cond.year == y) & (cond.state == "TX") & (cond.week_ending + pd.Timedelta(days=1) <= D)].sort_values("week_ending").tail(2).ci.mean()
            rows.append({"year": y, "m": m, "d2": d, "ci": c, "pl": pl.get((y, "TX")), "ab": 1 - hv.get((y, "TX")) / pl.get((y, "TX")),
                         "lbpa": pr.get((y, "TX")) * 480 / pl.get((y, "TX")), "uy": usda(y, "upland_yield", "TX", m),
                         "utx": usda(y, "upland_prod", "TX", m), "uus": usda(y, "upland_prod", "US", m), "final": pr.get((y, "US"))})
    T = pd.DataFrame(rows)
    T["hl"] = np.nan
    for m in PER:
        x = T[T.m == m]
        for i, r in x.iterrows():
            tr = x[x.year != r.year]
            b1 = np.polyfit(tr.d2, tr.ab, 1)
            b2 = np.polyfit(tr.ci, tr.lbpa, 1)
            if r.uy is None or pd.isna(r.uy) or pd.isna(r.utx) or pd.isna(r.uus):
                continue
            txd = r.pl * (1 - np.clip(np.polyval(b1, r.d2), 0, 0.95)) * r.uy / 480
            txr = r.pl * np.polyval(b2, r.ci) / 480
            T.loc[i, "hl"] = r.uus - r.utx + (txd + txr) / 2
    T["usda_up"] = T.uus
    T.to_pickle(os.path.join(refined.CACHE, "headline_bt.pkl"))
    return T


if __name__ == "__main__":
    T = main()
    print(T.groupby("m").apply(lambda g: pd.Series({"n": g.hl.notna().sum(), "rmse": float(np.sqrt(np.nanmean(np.log(g.hl / g.final) ** 2))) * 100})))
