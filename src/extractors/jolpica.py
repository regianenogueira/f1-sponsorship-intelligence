"""Extração Bronze da Jolpica F1 API (sucessora da Ergast)."""
import os

from src.common.db import upsert_payload
from src.common.http import fetch_json

BASE = os.getenv("JOLPICA_BASE", "https://api.jolpi.ca/ergast/f1")


def _ingest(conn, endpoint, season, rnd, url, snap, run_id):
    payload = fetch_json(url, snap)
    upsert_payload(conn, "jolpica", endpoint, season, rnd, url, payload, run_id)
    return payload


def ingest_calendar(conn, season, run_id):
    url = f"{BASE}/{season}/races.json?limit=100"
    _ingest(conn, "races", season, 0, url, f"jolpica_{season}_races.json", run_id)


def ingest_constructors(conn, season, run_id):
    url = f"{BASE}/{season}/constructors.json?limit=100"
    _ingest(conn, "constructors", season, 0, url, f"jolpica_{season}_constructors.json", run_id)


def ingest_standings(conn, season, run_id):
    url = f"{BASE}/{season}/constructorstandings.json?limit=100"
    _ingest(conn, "constructorstandings", season, 0, url,
            f"jolpica_{season}_constructorstandings.json", run_id)


def ingest_results(conn, season, run_id):
    """Uma chamada por rodada (≈23), particionado logicamente por (season, round)."""
    with conn.cursor() as cur:
        cur.execute(
            """SELECT payload FROM bronze.raw_payloads
               WHERE source='jolpica' AND endpoint='races' AND season=%s AND round=0""",
            (season,),
        )
        row = cur.fetchone()
    if row is None:
        raise RuntimeError("Calendário não encontrado no Bronze — rode ingest_calendar antes.")
    rounds = [int(r["round"]) for r in row[0]["MRData"]["RaceTable"]["Races"]]
    for rnd in rounds:
        url = f"{BASE}/{season}/{rnd}/results.json?limit=100"
        _ingest(conn, "results", season, rnd, url, f"jolpica_{season}_{rnd}_results.json", run_id)
