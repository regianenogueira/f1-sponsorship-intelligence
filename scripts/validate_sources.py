"""Pré-flight: valida ao vivo o contrato de cada fonte (proposta, seção 2.1).

- APIs REST (Jolpica, World Bank): falha (exit 1) se não responderem com o contrato esperado.
- Portais das equipes: apenas AVISO (bloqueio anti-bot é esperado; o pipeline usa o CSV curado).

Uso: python3 scripts/validate_sources.py | tee ../docs/validate_sources_output.txt
"""
import json
import os
import sys
import urllib.request

HEADERS = {"User-Agent": "F1SponsorshipIntelligence/1.0 (Academic Data Engineering Project)"}
SEASON = os.getenv("F1_SEASON", "2026")
JOLPICA = os.getenv("JOLPICA_BASE", "https://api.jolpi.ca/ergast/f1")

API_CHECKS = [
    (f"Jolpica - Calendário {SEASON}", f"{JOLPICA}/{SEASON}/races.json", "MRData"),
    (f"Jolpica - Construtores {SEASON}", f"{JOLPICA}/{SEASON}/constructors.json", "MRData"),
    (f"Jolpica - Classificação {SEASON}", f"{JOLPICA}/{SEASON}/constructorstandings.json", "MRData"),
    (f"Jolpica - Resultados rodada 1 ({SEASON})", f"{JOLPICA}/{SEASON}/1/results.json", "MRData"),
    ("World Bank - PIB (NY.GDP.MKTP.CD)",
     "https://api.worldbank.org/v2/country/all/indicator/NY.GDP.MKTP.CD?format=json&per_page=50&mrv=1", "list_2"),
    ("World Bank - População (SP.POP.TOTL)",
     "https://api.worldbank.org/v2/country/all/indicator/SP.POP.TOTL?format=json&per_page=50&mrv=1", "list_2"),
]

TEAM_PAGES = [
    ("Mercedes", "https://www.mercedesamgf1.com/partners"),
    ("Red Bull", "https://www.redbullracing.com/int-en/partners"),
    ("McLaren", "https://www.mclaren.com/racing/partners/"),
    ("Ferrari", "https://www.ferrari.com/en-EN/formula1/partners"),
    ("Aston Martin", "https://www.astonmartinf1.com/en-GB/partners"),
    ("Williams", "https://www.williamsf1.com/partners"),
    ("Haas", "https://www.haasf1team.com/partners"),
    ("RB (Visa Cash App)", "https://www.visacashapprb.com/en/partners"),
]


def _get(url: str, timeout: int = 20):
    return urllib.request.urlopen(urllib.request.Request(url, headers=HEADERS), timeout=timeout)


def check_sources() -> int:
    failures = 0
    print("=== 1. VALIDAÇÃO DE CONTRATO DAS APIS REST (JSON) ===")
    for name, url, expected in API_CHECKS:
        try:
            with _get(url) as resp:
                payload = json.loads(resp.read().decode("utf-8"))
                valid = (expected in payload) if expected != "list_2" else (
                    isinstance(payload, list) and len(payload) == 2)
                tag = "OK" if valid else "FALHA"
                failures += 0 if valid else 1
                print(f"[{tag}] {name} | HTTP {resp.status} | Schema válido: {valid}")
        except Exception as exc:
            failures += 1
            print(f"[FALHA] {name} | Falha ou timeout: {exc}")

    print("\n=== 2. ACESSIBILIDADE DOS PORTAIS DE PATROCINADORES (informativo) ===")
    for name, url in TEAM_PAGES:
        try:
            with _get(url) as resp:
                print(f"[OK] {name} | HTTP {resp.status} | URL final: {resp.geturl()}")
        except Exception as exc:
            print(f"[NOTA] {name} ({url}) bloqueio anti-bot/redirect ({exc}) -> usar CSV curado.")
    print(f"\nResumo: {failures} falha(s) em APIs (portais de equipes são apenas informativos).")
    return failures


if __name__ == "__main__":
    sys.exit(1 if check_sources() else 0)
