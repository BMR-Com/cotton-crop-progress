"""Probe: what gin-count data exists in free public USDA sources (temporary)."""
import os, re, requests, json
S = requests.Session(); S.headers["User-Agent"] = "Mozilla/5.0 (research data probe)"
out = []
def p(*a):
    out.append(" ".join(str(x) for x in a)); print(*a)
key = os.environ.get("USDA_API_KEY")
B = "https://quickstats.nass.usda.gov/api/"
try:
    r = S.get(B + "get_param_values/", params={"key": key, "param": "short_desc", "commodity_desc": "COTTON"}, timeout=120).json()
    sd = [x for x in r.get("short_desc", []) if re.search(r"GIN|OPERATION", x)]
    p("QUICKSTATS short_desc with GIN/OPERATION:", len(sd)); [p("  ", x) for x in sd]
    for x in sd:
        if "GIN" in x and "BALES" not in x:
            for lvl in ("STATE", "NATIONAL", "COUNTY"):
                q = S.get(B + "api_GET/", params={"key": key, "short_desc": x, "agg_level_desc": lvl, "year__GE": 2000, "format": "JSON"}, timeout=120)
                d = q.json().get("data", []) if q.status_code == 200 else []
                if d:
                    yrs = sorted({int(v["year"]) for v in d}); per = sorted({v["reference_period_desc"] for v in d}); sts = sorted({v.get("state_alpha", "") for v in d})
                    p(f"  {x} | {lvl}: {len(d)} rows, years {yrs[0]}-{yrs[-1]}, periods {per[:8]}, states {sts[:20]}")
                    if lvl == "STATE":
                        tx = sorted([(int(v['year']), v['reference_period_desc'], v['Value']) for v in d if v.get('state_alpha') == 'TX'])[-30:]
                        p("    TX:", tx)
except Exception as e:
    p("quickstats error", e)
# ESMIS: Cotton Ginnings Annual Summary + semi-monthly report text: look for gin counts
for q in ("Cotton Ginnings Annual", "Cotton Ginnings"):
    try:
        h = S.get("https://esmis.nal.usda.gov/catalog", params={"q": q}, timeout=60).text
        pubs = sorted(set(re.findall(r'/concern/publications/[a-z0-9]+', h)))
        p("ESMIS search", q, pubs[:6])
        for pub in pubs[:3]:
            ph = S.get("https://esmis.nal.usda.gov" + pub, timeout=60).text
            title = re.search(r"<title>(.*?)</title>", ph, re.S)
            files = re.findall(r'href="([^"]+\.(?:txt|pdf))"', ph)
            p(" ", pub, title.group(1).strip()[:80] if title else "", "files", len(files), files[:3])
            txt = [f for f in files if f.endswith(".txt")][:1]
            for f in txt:
                u = f if f.startswith("http") else "https://esmis.nal.usda.gov" + f
                t = S.get(u, timeout=60).text
                for ln in t.splitlines():
                    if re.search(r"[Aa]ctive gins|gins|Gins", ln):
                        p("    |", ln[:150])
                # print Texas lines around "gins"
                i = t.find("ctive")
                p("    excerpt:", t[max(0, i - 1500): i + 2500].replace("\n", "\n    > ") if i > 0 else "(no 'active')")
    except Exception as e:
        p("esmis error", q, e)
open("data/ginning/_probe.txt", "w").write("\n".join(out))
