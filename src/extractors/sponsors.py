"""CSV curado de patrocinadores -> bronze.raw_sponsors (com proveniência)."""
import csv
import os
from pathlib import Path


def ingest_sponsors(conn, season, run_id):
    path = Path(os.getenv("DATA_DIR", "/opt/airflow/data")) / "curated" / "team_sponsors.csv"
    with open(path, newline="", encoding="utf-8") as f:
        rows = [r for r in csv.DictReader(f) if int(r["season"]) == season]
    if not rows:
        raise ValueError(f"Nenhum patrocinador curado para a temporada {season}")
    with conn.cursor() as cur:
        for r in rows:
            cur.execute(
                """
                INSERT INTO bronze.raw_sponsors
                  (season, constructor_id, sponsor_name, sector, tier, source_url,
                   collected_at, evidence_level, dag_run_id)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (season, constructor_id, sponsor_name) DO UPDATE SET
                  sector=EXCLUDED.sector, tier=EXCLUDED.tier, source_url=EXCLUDED.source_url,
                  collected_at=EXCLUDED.collected_at, evidence_level=EXCLUDED.evidence_level,
                  dag_run_id=EXCLUDED.dag_run_id, ingestion_timestamp=now()
                """,
                (season, r["constructor_id"].strip(), r["sponsor_name"].strip(),
                 r["sector"].strip(), r["tier"].strip(), r["source_url"].strip(),
                 r["collected_at"], r.get("evidence_level", "page_extract").strip(), run_id),
            )
