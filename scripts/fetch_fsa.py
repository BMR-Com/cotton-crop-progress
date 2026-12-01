#!/usr/bin/env python3
"""
FSA Crop Acreage Data (acres reported to FSA; releases monthly from August through January).
For every release from 2014 onward, sums the county_data sheet's cotton rows by state, cotton type
(UPLAND / ELS) and irrigation practice: planted, failed, prevented, volunteer and not-planted acres.

Output: data/fsa/fsa_cotton_state.csv
  crop_year, release (date of the data), state, type, irr, planted, failed, prevented, volunteer, not_planted
and data/fsa/fsa_cotton_county.csv (upland only, irrigation practices summed; from 2012 for county weights)
  crop_year, release, state, county, fips, planted, failed
Each file is appended as soon as it is processed (data/fsa/processed.txt / processed_county.txt list files done).
"""
import io, os, re, sys, zipfile
import requests
import pandas as pd

PAGE = "https://www.fsa.usda.gov/tools/informational/freedom-information-act-foia/electronic-reading-room/frequently-requested/crop-acreage-data"
ROOT = "https://www.fsa.usda.gov"
OUT = "data/fsa"
H = {"User-Agent": "Mozilla/5.0 (BMR-Com research)"}
FIRST_YEAR = 2014
FIRST_COUNTY_YEAR = 2012
COLS = {"planted acres": "planted", "failed acres": "failed", "prevented acres": "prevented",
        "volunteer acres": "volunteer", "not planted acres": "not_planted"}


def read_sheet(xb, name):
    for eng in ("calamine", None):
        try:
            return pd.read_excel(io.BytesIO(xb), sheet_name=name, engine=eng) if eng else pd.read_excel(io.BytesIO(xb), sheet_name=name)
        except Exception as e:
            err = e
    raise err


def release_date(xb, fname):
    try:
        d = pd.read_excel(io.BytesIO(xb), sheet_name=0, header=None, nrows=4, engine="calamine")
        for v in d.values.ravel():
            t = pd.to_datetime(v, errors="coerce")
            if pd.notna(t) and 2000 < t.year < 2100:
                return t.date().isoformat()
    except Exception:
        pass
    m = re.search(r"(\d{2})(\d{2})(\d{2})(?!\d)", fname)          # e.g. ..._110921 -> 2021-11-09
    if m:
        return f"20{m.group(3)}-{m.group(1)}-{m.group(2)}"
    return None


def cotton_rows(xb):
    try:
        sheets = pd.ExcelFile(io.BytesIO(xb), engine="calamine").sheet_names
    except Exception:
        sheets = pd.ExcelFile(io.BytesIO(xb)).sheet_names
    name = next((s for s in sheets if "county_data" in s.lower()), None)
    if not name:
        print("  no county_data sheet; sheets:", sheets[:8])
        return None
    d = read_sheet(xb, name)
    if "crop" not in [str(c).strip().lower() for c in d.columns]:      # 2024+ files put a title row above the header
        for i in range(min(6, len(d))):
            row = [str(x).strip() for x in d.iloc[i].tolist()]
            if "Crop" in row and any("Planted" in x for x in row):
                d.columns = row
                d = d.iloc[i + 1:]
                break
    d.columns = [str(c).strip() for c in d.columns]
    lc = {c.lower(): c for c in d.columns}
    crop = lc.get("crop")
    if not crop:
        return None
    d = d[d[crop].astype(str).str.upper().str.contains("COTTON", na=False)].copy()
    d["type"] = d[crop].astype(str).str.upper().str.replace(r"COTTON\s+", "", regex=True).str.strip()
    d["irr"] = d[lc["irrigation practice"]].astype(str).str.upper().str.strip() if "irrigation practice" in lc else "ALL"
    keep = {lc[k]: v for k, v in COLS.items() if k in lc}
    for c in keep:
        d[c] = pd.to_numeric(d[c], errors="coerce").fillna(0)
    return d, lc, keep


def cotton_by_state(xb):
    r = cotton_rows(xb)
    if r is None:
        return None
    d, lc, keep = r
    return d.groupby([lc["state"], "type", "irr"])[list(keep)].sum().reset_index().rename(columns={lc["state"]: "state", **keep})


def cotton_by_county(xb):
    """Upland planted and failed acres by county (irrigation practices summed), with the 5-digit FIPS code."""
    r = cotton_rows(xb)
    if r is None:
        return None
    d, lc, keep = r
    d = d[d.type.str.contains("UPLAND") & ~d.type.str.contains("SEED")]
    sc = next((lc[k] for k in lc if k.replace("_", " ") in ("state code", "state fips", "st code")), None)
    cc = next((lc[k] for k in lc if k.replace("_", " ") in ("county code", "county fips", "cnty code")), None)
    cn = lc.get("county") or next((lc[k] for k in lc if "county" in k and "code" not in k), None)
    if cn is None or not (sc and cc):
        print("  county columns:", list(d.columns)[:20])
    if cn is None:
        return None
    d["county"] = d[cn].astype(str).str.upper().str.strip()
    if sc and cc:
        s_ = pd.to_numeric(d[sc], errors="coerce")
        c_ = pd.to_numeric(d[cc], errors="coerce")
        d["fips"] = [f"{int(a):02d}{int(b):03d}" if pd.notna(a) and pd.notna(b) else "" for a, b in zip(s_, c_)]
    else:
        d["fips"] = ""
    inv = {v: k for k, v in keep.items()}
    for v in ("planted", "failed"):
        if v not in inv:
            d[v] = 0.0
            inv[v] = v
    g = d.groupby([lc["state"], "county", "fips"])[[inv["planted"], inv["failed"]]].sum().reset_index()
    g.columns = ["state", "county", "fips", "planted", "failed"]
    return g[(g.planted + g.failed) > 0]


def main():
    os.makedirs(OUT, exist_ok=True)
    done_path, out_path = f"{OUT}/processed.txt", f"{OUT}/fsa_cotton_state.csv"
    done = set(open(done_path).read().split()) if os.path.exists(done_path) else set()
    cdone_path, cout_path = f"{OUT}/processed_county.txt", f"{OUT}/fsa_cotton_county.csv"
    cdone = set(open(cdone_path).read().split()) if os.path.exists(cdone_path) else set()
    html = requests.get(PAGE, headers=H, timeout=90).text
    links = re.findall(r'<a[^>]+href="([^"]+?\.(?:zip|xlsx)|/documents/[A-Za-z0-9_-]+)"[^>]*>(.*?)</a>', html, flags=re.S)
    links = [(h, t) for h, t in links if "acreage data" in re.sub("<[^>]+>", "", t).lower() or h.endswith((".zip", ".xlsx"))]
    open(f"{OUT}/links.txt", "w").write("\n".join(f"{h}\t{re.sub('<[^>]+>', '', t).strip()}" for h, t in links))
    for href, text in links:
        fname = href.rsplit("/", 1)[-1]
        label = re.sub("<[^>]+>", "", text)
        m = re.match(r"\s*(20\d\d)", label) or re.match(r"(20\d\d)", fname)
        if not m:
            continue
        year = int(m.group(1))
        need_state = year >= FIRST_YEAR and fname not in done
        need_county = year >= FIRST_COUNTY_YEAR and fname not in cdone
        if not (need_state or need_county):
            continue
        url = href if href.startswith("http") else ROOT + href
        try:
            resp = requests.get(url, headers=H, timeout=300)
            b = resp.content
            if "html" in (resp.headers.get("content-type") or ""):     # /documents/<id> is a landing page → follow its file link
                m2 = re.search(r'href="([^"]+?\.(?:zip|xlsx))"', resp.text)
                if not m2:
                    print("no file link on", url); continue
                fu = m2.group(1)
                b = requests.get(fu if fu.startswith("http") else ROOT + fu, headers=H, timeout=300).content
            files = []
            try:
                z = zipfile.ZipFile(io.BytesIO(b))
                names = z.namelist()
                if any(n.startswith("xl/") for n in names):        # the download is itself an .xlsx
                    files = [(fname + ".xlsx", b)]
                else:
                    files = [(n, z.read(n)) for n in names if n.lower().endswith((".xlsx", ".xls"))]
            except zipfile.BadZipFile:
                files = [(fname, b)]
            n_rows, n_cty = 0, 0
            lab = re.search(r"as of\s+([A-Za-z]+\.?\s+\d{1,2},?\s+20\d\d)", label)
            rd = pd.to_datetime(lab.group(1).replace(".", ""), errors="coerce") if lab else pd.NaT
            for n, xb in files:
                rel = rd.date().isoformat() if pd.notna(rd) else (release_date(xb, n) or release_date(xb, fname))
                if need_state:
                    g = cotton_by_state(xb)
                    if g is not None and len(g):
                        g.insert(0, "release", rel)
                        g.insert(0, "crop_year", year)
                        g["file"] = fname
                        g.to_csv(out_path, mode="a", header=not os.path.exists(out_path), index=False)
                        n_rows += len(g)
                if need_county:
                    try:
                        c = cotton_by_county(xb)
                    except Exception as e:
                        print("  county parse failed", n, e)
                        c = None
                    if c is not None and len(c):
                        c.insert(0, "release", rel)
                        c.insert(0, "crop_year", year)
                        c.to_csv(cout_path, mode="a", header=not os.path.exists(cout_path), index=False)
                        n_cty += len(c)
            print(f"{label.strip()[:60]} ({fname}): {n_rows} state rows, {n_cty} county rows", flush=True)
            if need_state:
                done.add(fname)
                open(done_path, "w").write("\n".join(sorted(done)))
            if need_county:
                cdone.add(fname)
                open(cdone_path, "w").write("\n".join(sorted(cdone)))
        except Exception as e:
            print("skip", fname, e, flush=True)
    if os.path.exists(out_path):
        d = pd.read_csv(out_path).drop_duplicates(["crop_year", "release", "state", "type", "irr"], keep="last")
        d.sort_values(["crop_year", "release", "state", "type", "irr"]).to_csv(out_path, index=False)
    if os.path.exists(cout_path):
        d = pd.read_csv(cout_path, dtype={"fips": str}).drop_duplicates(["crop_year", "release", "state", "county", "fips"], keep="last")
        d.sort_values(["crop_year", "release", "state", "county"]).to_csv(cout_path, index=False)


if __name__ == "__main__":
    sys.exit(main())
