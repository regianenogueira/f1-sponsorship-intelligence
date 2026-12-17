"""Acesso ao PostgreSQL e helpers de gravação idempotente (UPSERT)."""
import hashlib
import json
import os
from contextlib import contextmanager
from pathlib import Path

import psycopg2


@contextmanager
def connect():
    """Conexão com commit/rollback automático e fechamento garantido."""
    conn = psycopg2.connect(os.environ["F1_DB_URL"])
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def run_sql_file(conn, rel_path: str, params: dict | None = None) -> None:
    """Executa um arquivo de sql/ com parâmetros nomeados (%(season)s)."""
    sql = (Path(os.getenv("SQL_DIR", "/opt/airflow/sql")) / rel_path).read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(sql, params or {})


def payload_hash(payload) -> str:
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


def upsert_payload(conn, source, endpoint, season, rnd, url, payload, run_id) -> None:
    """Idempotente: mesma chave natural (source, endpoint, season, round) -> atualiza, nunca duplica."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO bronze.raw_payloads
              (source, endpoint, season, round, source_url, payload, payload_hash, dag_run_id)
            VALUES (%s, %s, %s, %s, %s, %s::jsonb, %s, %s)
            ON CONFLICT (source, endpoint, season, round) DO UPDATE SET
              source_url = EXCLUDED.source_url,
              payload = EXCLUDED.payload,
              payload_hash = EXCLUDED.payload_hash,
              dag_run_id = EXCLUDED.dag_run_id,
              ingestion_timestamp = now()
            """,
            (source, endpoint, season, rnd, url, json.dumps(payload),
             payload_hash(payload), run_id),
        )
