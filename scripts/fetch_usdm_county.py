#!/usr/bin/env python3
"""
US Drought Monitor at county level, weighted by each county's upland cotton acres, by cotton region.

Counties: USDM county statistics (usdmdataservices.unl.edu, % of county area in D0-D4, cumulative), every
cotton state, weekly. Weights: FSA reported upland acres (planted + failed) by county in the previous
season's final release (data/fsa/fsa_cotton_county.csv; earliest season available before that).
Regions: WTX (Texas High Plains + Low Rolling Plains, NASS districts via data/westtx/nass_county.csv),
RTX (rest of Texas), SW (OK, KS, NM), DELTA (AR, LA, MS, MO, TN), SE (AL, FL, GA, NC, SC, VA),
WEST (AZ, CA), US (all cotton counties).

Output: data/drought/usdm_cotton_region.csv  week, region, d0..d4 (% of cotton area, cumulative), acres
        data/drought/usdm_county_sw.csv     year, month, fips, i2 (monthly mean of D2+D3+D4 cumulative = D2+2xD3+3xD4),
                                            Texas, Oklahoma, Kansas and New Mexico cotton counties, March-October
Keeps completed years; refreshes the latest two. Env: USDM_FIRST (default 2009).
"""
import io, os, sys, time
from datetime import date
import numpy as np
import pandas as pd
import requests

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "data", "drought", "usdm_cotton_region.csv")
OUT_CTY = os.path.join(ROOT, "data", "drought", "usdm_county_sw.csv")
SW_STATES = ("TX", "OK", "KS", "NM")
FSA = os.path.join(ROOT, "data", "fsa", "fsa_cotton_county.csv")
TXC = os.path.join(ROOT, "data", "westtx", "nass_county.csv")
FIRST = int(os.environ.get("USDM_FIRST", "2009"))
THIS = date.today().year
WEST_DISTRICTS = ("NORTHERN HIGH PLAINS", "SOUTHERN HIGH PLAINS", "NORTHERN LOW PLAINS", "SOUTHERN LOW PLAINS")
REGION = {"TX": "RTX", "OK": "SW", "KS": "SW", "NM": "SW", "AR": "DELTA", "LA": "DELTA", "MS": "DELTA", "MO": "DELTA",
          "TN": "DELTA", "AL": "SE", "FL": "SE", "GA": "SE", "NC": "SE", "SC": "SE", "VA": "SE", "AZ": "WEST", "CA": "WEST"}
FIPS_ST = {"01": "AL", "04": "AZ", "05": "AR", "06": "CA", "12": "FL", "13": "GA", "20": "KS", "22": "LA", "28": "MS",
           "29": "MO", "35": "NM", "37": "NC", "40": "OK", "45": "SC", "47": "TN", "48": "TX", "51": "VA"}
NAME_ST = {"ALABAMA": "AL", "ARIZONA": "AZ", "ARKANSAS": "AR", "CALIFORNIA": "CA", "FLORIDA": "FL", "GEORGIA": "GA",
           "KANSAS": "KS", "LOUISIANA": "LA", "MISSISSIPPI": "MS", "MISSOURI": "MO", "NEW MEXICO": "NM",
           "NORTH CAROLINA": "NC", "OKLAHOMA": "OK", "SOUTH CAROLINA": "SC", "TENNESSEE": "TN", "TEXAS": "TX", "VIRGINIA": "VA"}
S = requests.Session()
S.headers.update({"User-Agent": "Mozilla/5.0 (research data fetch)", "Accept": "application/json"})


def norm_name(x):
    return str(x).upper().replace(" COUNTY", "").replace(" PARISH", "").replace(".", "").replace("'", "").strip()


def weights():
    """{crop_year: Series(fips -> acres)} using the previous season's final FSA release."""
    f = pd.read_csv(FSA, dtype={"fips": str})
    f["st"] = f.state.astype(str).str.upper().str.strip().map(NAME_ST)
    f = f[f.st.notna()].copy()
    f["fips"] = f.fips.fillna("").astype(str).str.replace(r"\.0$", "", regex=True)
    f.loc[f.fips.str.len() == 4, "fips"] = "0" + f.fips
    f["acres"] = f.planted.fillna(0) + f.failed.fillna(0)
    # key: FIPS when the FSA file carries the codes, else state|county name
    f["fips"] = np.where(f.fips.str.len() == 5, f.fips, f.st + "|" + f.county.map(norm_name))
    last = f.groupby("crop_year").release.max()
    fin = f[f.release == f.crop_year.map(last)]
    by = {int(y): g.groupby("fips").acres.sum() for y, g in fin.groupby("crop_year")}
    names = fin.drop_duplicates("fips").set_index("fips")[["st", "county"]]
    return by, names


def get(url):
    for a in range(4):
        try:
            r = S.get(url, timeout=300)
            if r.status_code == 200:
                return r
            print("  http", r.status_code, url[:140])
        except Exception as e:
            print("  retry", e)
        time.sleep(5 * (a + 1))
    return None


def fetch_state(st, y):
    u = ("https://usdmdataservices.unl.edu/api/CountyStatistics/GetDroughtSeverityStatisticsByAreaPercent"
         f"?aoi={st}&startdate=1/1/{y}&enddate=12/31/{y}&statisticsType=1")
    r = get(u)
    if r is None:
        return None
    try:
        d = pd.DataFrame(r.json())
    except Exception:
        d = pd.read_csv(io.StringIO(r.text))
    if not len(d):
        return None
    cols = {c.lower(): c for c in d.columns}
    fc = cols.get("fips") or next((c for c in d.columns if "fips" in c.lower()), None)
    wc = cols.get("validstart") or cols.get("mapdate") or next((c for c in d.columns if "valid" in c.lower() or "date" in c.lower()), None)
    out = pd.DataFrame({"fips": d[fc].astype(str).str.zfill(5), "week": pd.to_datetime(d[wc]).dt.strftime("%Y-%m-%d")})
    cn = cols.get("county")
    out["alt"] = st + "|" + (d[cn].map(norm_name) if cn else "")
    for k in ("d0", "d1", "d2", "d3", "d4"):
        out[k] = pd.to_numeric(d[cols[k]], errors="coerce").fillna(0) if k in cols else 0.0
    return out


def main():
    W, _ = weights()
    tx = pd.read_csv(TXC, dtype={"county_fips": str})
    wtx = set(tx[tx.district.astype(str).str.upper().isin(WEST_DISTRICTS)].county_fips.str.zfill(5))
    have = pd.read_csv(OUT) if os.path.exists(OUT) else pd.DataFrame()
    have_years = set(pd.to_datetime(have.week).dt.year) if len(have) else set()
    if len(have):                     # a year with a region short of weeks (a state request failed) is fetched again
        wk = have.assign(y=pd.to_datetime(have.week).dt.year).groupby(["y", "region"]).week.nunique().unstack()
        have_years -= set(wk.index[(wk.min(axis=1) < 40) & (wk.index < THIS) & (wk.index > FIRST)])
    hc = pd.read_csv(OUT_CTY, dtype={"fips": str}) if os.path.exists(OUT_CTY) else pd.DataFrame()
    have_cty = set(hc.year) if len(hc) else set()
    cty_rows = []
    yrs_w = sorted(W)
    rows = []
    for y in range(FIRST, THIS + 1):
        need_reg = not (y in have_years and y < THIS - 1)
        need_cty = not (y in have_cty and y < THIS - 1)
        if not (need_reg or need_cty):
            continue
        wy = W.get(y - 1) if (y - 1) in W else W[yrs_w[0]] if y - 1 < yrs_w[0] else W[yrs_w[-1]]
        fr = []
        for st in (sorted(set(FIPS_ST.values())) if need_reg else SW_STATES):
            d = fetch_state(st, y)
            if d is None:
                print(f"usdm {st} {y}: failed")
                continue
            fr.append(d)
            time.sleep(1)
        if not fr:
            continue
        d = pd.concat(fr, ignore_index=True)
        if need_cty:
            anyw = set().union(*[set(v.index) for v in W.values()])
            c = d[d.fips.str[:2].map(FIPS_ST).isin(SW_STATES) & (d.fips.isin(anyw) | d.alt.isin(anyw) | d.fips.isin(set(tx.county_fips.str.zfill(5))))].copy()
            c["i2"] = c.d2 + c.d3 + c.d4
            c["month"] = pd.to_datetime(c.week).dt.month
            c = c[c.month.between(3, 10)].groupby(["fips", "month"]).i2.mean().round(2).reset_index()
            c["year"] = y
            cty_rows.append(c)
        if not need_reg:
            continue
        d["w"] = d.fips.map(wy).fillna(d.alt.map(wy)).fillna(0)
        d = d[d.w > 0]
        d["region"] = np.where(d.fips.isin(wtx), "WTX", d.fips.str[:2].map(FIPS_ST).map(REGION))
        for reg, g0 in list(d.groupby("region")) + [("US", d)]:
            for wk, g in g0.groupby("week"):
                r = {"week": wk, "region": reg, "acres": round(float(g.w.sum()))}
                for k in ("d0", "d1", "d2", "d3", "d4"):
                    r[k] = round(float(np.average(g[k], weights=g.w)), 3)
                rows.append(r)
        print(f"usdm {y}: {d.fips.nunique()} cotton counties, {d.week.nunique()} weeks", flush=True)
    if cty_rows:
        c = pd.concat(cty_rows)
        old = hc[~hc.year.isin(set(c.year))] if len(hc) else hc
        pd.concat([old, c])[["year", "month", "fips", "i2"]].sort_values(["year", "fips", "month"]).to_csv(OUT_CTY, index=False)
        print(f"county file: {len(c)} rows, years {c.year.min()}-{c.year.max()}")
    if rows:
        new = pd.DataFrame(rows)
        # replace only the weeks fetched again (a year's first map can fall in the previous December)
        key = set(zip(new.week, new.region))
        old = have[[k not in key for k in zip(have.week, have.region)]] if len(have) else have
        pd.concat([old, new]).sort_values(["region", "week"])[["week", "region", "d0", "d1", "d2", "d3", "d4", "acres"]].to_csv(OUT, index=False)


if __name__ == "__main__":
    sys.exit(main())
