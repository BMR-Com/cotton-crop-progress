#!/usr/bin/env python3
"""NASS Cotton Ginnings Annual Summary: number of active gins by state and county (Quick Stats, from the 2014 crop;
published each May for the crop just ginned). Needs USDA_API_KEY.
Output: data/ginning/active_gins.csv  year, level, state, county_fips, county, asd, gins"""
import os, sys, time
import requests
import pandas as pd

OUT = "data/ginning/active_gins.csv"
B = "https://quickstats.nass.usda.gov/api/api_GET/"


def main():
    key = os.environ.get("USDA_API_KEY")
    if not key:
        print("no USDA_API_KEY"); return
    rows = []
    for lvl in ("NATIONAL", "STATE", "COUNTY"):
        r = requests.get(B, params={"key": key, "short_desc": "COTTON - NUMBER OF ACTIVE GINS", "agg_level_desc": lvl,
                                    "year__GE": 2000, "format": "JSON"}, timeout=180)
        d = r.json().get("data", []) if r.status_code == 200 else []
        doms = sorted({x.get("domain_desc", "") for x in d})
        print(lvl, len(d), "rows; domains", doms[:10])
        for x in d:
            if x.get("domain_desc", "TOTAL") != "TOTAL":
                continue
            try:
                v = float(str(x["Value"]).replace(",", ""))
            except ValueError:
                continue
            rows.append({"year": int(x["year"]), "level": lvl.lower(), "state": x.get("state_alpha", ""),
                         "county_fips": (x.get("state_fips_code", "") + x.get("county_code", "")) if lvl == "COUNTY" else "",
                         "county": x.get("county_name", ""), "asd": x.get("asd_desc", ""), "gins": v})
        time.sleep(1)
    if rows:
        d = pd.DataFrame(rows).drop_duplicates(["year", "level", "state", "county_fips", "county"], keep="last")
        d.sort_values(["level", "state", "county", "year"]).to_csv(OUT, index=False)
        s = d[(d.level == "state") & (d.state == "TX")].set_index("year").gins
        print("TX active gins:", s.to_dict())


if __name__ == "__main__":
    sys.exit(main())
