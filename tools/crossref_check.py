"""Verify references against Crossref. Input: lines 'doi:<doi>' or 'title:<text>'. Prints a normalized record per entry."""
import json, sys, time, urllib.parse, urllib.request
sys.stdout.reconfigure(encoding="utf-8")
UA = {"User-Agent": "reference-checker/1.0 (academic citation verification)"}
def get(url):
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=30) as r:
        return json.load(r)["message"]
def fmt(m):
    auth = ", ".join(f"{a.get('given','')} {a.get('family','')}".strip() for a in m.get("author", []))
    yr = (m.get("issued", {}).get("date-parts") or [[None]])[0][0]
    venue = (m.get("container-title") or [""])[0]
    return f"{m.get('DOI')} | {yr} | {(m.get('title') or [''])[0]} | {auth} | {venue} | vol={m.get('volume','')} no={m.get('issue','')} pp={m.get('page','')} art={m.get('article-number','')} | type={m.get('type')}"
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.strip()
    if not line or line.startswith("#"): continue
    kind, _, val = line.partition(":")
    try:
        if kind == "doi":
            print("OK  ", fmt(get("https://api.crossref.org/works/" + urllib.parse.quote(val))))
        else:
            items = get("https://api.crossref.org/works?rows=2&query.bibliographic=" + urllib.parse.quote(val))["items"]
            for it in items: print("FIND", fmt(it))
    except Exception as e:
        print("FAIL", line, e)
    time.sleep(0.3)
