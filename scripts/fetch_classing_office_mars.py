#!/usr/bin/env python3
"""
Classing by office from the AMS MyMarketNews API (per-office "Classing Office Weekly Quality Report", CNWQCO-xx).

Fills weeks missing from data/classing/office.csv (the PDF combined report stopped being archived on ESMIS after
Sep 2025, and the AMS site only keeps the current week). Only (report_date, office) pairs not already in the file
are added; existing rows are never changed.

report_date follows the PDF series: the Friday release, i.e. the Thursday week-ending date + 1 day.
Env: AMS_API_KEY (required), OFFICE_MARS_FROM (YYYY-MM-DD, default: 450 days ago)
"""
import os, re, sys, time
from datetime import date, timedelta
import requests
import pandas as pd

KEY = os.environ["AMS_API_KEY"]
API = "https://marsapi.ams.usda.gov/services/v3.1/reports"
CSV = "data/classing/office.csv"
START = date.fromisoformat(os.environ.get("OFFICE_MARS_FROM") or (date.today() - timedelta(days=450)).isoformat())
OFFICES = ["Abilene", "Corpus Christi", "Dumas", "Florence", "Lamesa", "Lubbock", "Macon", "Memphis", "Rayville", "Visalia"]


def crop_year(d):
    return d.year if d.month >= 7 else d.year - 1


def num(x):
    try:
        return float(str(x).replace(",", ""))
    except (TypeError, ValueError):
        return None


def get(url, params=None):
    for a in range(5):
        try:
            r = requests.get(url, params=params, auth=(KEY, ""), timeout=300)
            if r.status_code == 200:
                return r.json()
            print("  http", r.status_code, url, str(params)[:80], r.text[:200])
        except Exception as e:
            print("  retry", e)
        time.sleep(5 * (a + 1))
    return None


def office_reports():
    """{office: slug_id} for the per-office weekly quality reports."""
    lst = get(API) or []
    out = {}
    for r in lst:
        t = f"{r.get('report_title', '')} {r.get('slug_name', '')}"
        if "Classing Office" in t and "Weekly" in t and "Quality" in t:
            for o in OFFICES:
                if t.lower().startswith(o.lower()) or f" {o.lower()} " in f" {t.lower()} ":
                    out.setdefault(o, r.get("slug_id"))
    print("office reports:", out)
    return out


def bales_rows(office, slug, debug=False):
    """Long-format results: attribute_Name / attribute_Value with group / category. Bales classed rows are the
    attributes whose name mentions bales; the week/season split is read from whichever field carries it."""
    rows, combos = [], {}
    a = START
    while a <= date.today():
        b = min(a + timedelta(days=92), date.today())
        j = get(f"{API}/{slug}", {"q": f"report_begin_date={a:%m/%d/%Y}:{b:%m/%d/%Y}", "allSections": "true"})
        secs = j if isinstance(j, list) else ([j] if j else [])
        for sec in secs:
            for r in sec.get("results") or []:
                key = (r.get("group"), r.get("category"), r.get("attribute_Name"), r.get("report_Period") or r.get("period"))
                combos[key] = combos.get(key, 0) + 1
                if debug and r.get("attribute_Name") == "Bales Classed" and combos[key] <= 2:
                    print("  bales row:", {k: v for k, v in r.items() if not k.startswith(("market_", "office_", "slug", "published"))})
                nm = " ".join(str(r.get(k) or "") for k in ("group", "category", "attribute_Name")).lower()
                if "bale" not in nm or (r.get("commodity") or "Upland") != "Upland":
                    continue
                per = " ".join(str(r.get(k) or "") for k in ("report_Period", "period", "group", "category", "attribute_Name")).lower()
                per = "season" if "season" in per else ("week" if "week" in per else None)
                v = num(r.get("attribute_Value"))
                try:
                    we = pd.to_datetime(r.get("report_End_Date") or r.get("report_end_date")).date()
                except Exception:
                    continue
                if per and v is not None:
                    rows.append({"we": we, "per": per, "bales": v, "gs": r.get("gin_State")})
        a = b + timedelta(days=1)
    if debug:
        for k, n in sorted(combos.items(), key=lambda x: -x[1])[:60]:
            print("  combo", n, k)
    if not rows:
        return []
    d = pd.DataFrame(rows)
    # offices report by gin state too: take the office total if a total row exists, else sum the states
    tot = d[d.gs.fillna("").str.lower().str.contains("total|all")]
    d = (tot if len(tot) else d).groupby(["we", "per"]).bales.sum().unstack()
    out = []
    for we, r in d.iterrows():
        rd = we + timedelta(days=1)
        out.append({"report_date": rd.isoformat(), "crop_year": crop_year(rd), "office": office,
                    "week": r.get("week"), "season": r.get("season"), "file": f"mars:{slug}"})
    return out


def main():
    old = pd.read_csv(CSV)
    have = set(zip(old.report_date, old.office))
    new = []
    o2 = old.set_index(["report_date", "office"])
    for office, slug in office_reports().items():
        allr = bales_rows(office, slug, debug=(office == "Lubbock"))
        ov = [(r, o2.loc[(r["report_date"], office)]) for r in allr if (r["report_date"], office) in have]
        if ov:   # cross-check against the PDF series where both exist
            dif = max(abs((r["season"] or 0) - (float(x["season"]) if not hasattr(x["season"], "iloc") else float(x["season"].iloc[0]))) for r, x in ov)
            print(f"  {office}: {len(ov)} overlapping weeks, max season-bales difference vs PDF {dif:,.0f}")
        rs = [r for r in allr if (r["report_date"], r["office"]) not in have]
        print(f"  {office}: {len(rs)} new weeks")
        new += rs
    if new:
        df = pd.concat([old, pd.DataFrame(new)], ignore_index=True)
        df = df.drop_duplicates(["report_date", "office"], keep="first").sort_values(["report_date", "office"])
        df.to_csv(CSV, index=False, columns=["report_date", "crop_year", "office", "week", "season", "file"])
    print(f"::notice::office classing (MARS): {len(new)} office-weeks added from {START}")
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from fetch_classing_office import gap_check
    gap_check(pd.read_csv(CSV))


if __name__ == "__main__":
    sys.exit(main())
