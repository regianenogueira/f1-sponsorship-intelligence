"""Extração Bronze do World Bank (população e PIB)."""
from src.common.db import upsert_payload
from src.common.http import fetch_json

INDICATORS = ["SP.POP.TOTL", "NY.GDP.MKTP.CD"]


def ingest_indicators(conn, season, run_id):
    # mrv=5: últimos 5 anos disponíveis (o mais recente costuma vir nulo para alguns países)
    for ind in INDICATORS:
        url = (f"https://api.worldbank.org/v2/country/all/indicator/{ind}"
               f"?format=json&per_page=2000&mrv=5")
        payload = fetch_json(url, f"worldbank_{ind}.json")
        # contrato: lista de 2 posições [metadata, registros]
        if not (isinstance(payload, list) and len(payload) == 2):
            raise ValueError(f"Contrato inesperado do World Bank para {ind}")
        upsert_payload(conn, "worldbank", ind, season, 0, url, payload, run_id)
