"""Extrai nomes de marcas (alt/title de <img>) das páginas oficiais de parceiros das equipes.
Gera CANDIDATOS para auditoria manual -> data/curated/team_sponsors.csv (não roda na DAG).
Uso: python3 scripts/extract_partners.py mercedes https://www.mercedesamgf1.com/partners
"""
import re, sys, html, urllib.request

UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
NOISE = re.compile(r"(logo|footer|header|white|wht|black|icon|partner|hero|image|banner)", re.I)

def candidates(url: str) -> list[str]:
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    page = urllib.request.urlopen(req, timeout=25).read().decode("utf-8", "ignore")
    alts = re.findall(r'<img[^>]+(?:alt|title)="([^"]{2,60})"', page)
    names = {NOISE.sub("", html.unescape(a)).strip(" -_|") for a in alts}
    return sorted(n for n in names if len(n) >= 2)

if __name__ == "__main__":
    team, url = sys.argv[1], sys.argv[2]
    for n in candidates(url):
        print(f"2026,{team},{n},<SETOR>,<TIER>,{url},<DATA>,page_extract")
