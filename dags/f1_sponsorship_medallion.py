"""
F1 Sponsorship Intelligence — pipeline Medalhão.

Dia 2: preflight + camada Bronze. Silver, Quality e Gold entram nos Dias 3–5.
Agendada às segundas 06:00 UTC (pós-GP). O Param `season` permite backfill por temporada.
A DAG só ORQUESTRA: a lógica fica em src/ (e sql/).
"""
import logging
import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context
from airflow.utils.task_group import TaskGroup

from src.common import db
from src.extractors import jolpica, sponsors, worldbank

log = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "data-eng",
    "retries": 3,
    "retry_delay": timedelta(seconds=int(os.getenv("RETRY_DELAY_SECONDS", "30"))),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=10),
    # Dia 5: on_failure_callback / on_retry_callback gravando em ops.pipeline_alerts
}


def _ctx():
    c = get_current_context()
    return int(c["params"]["season"]), c["run_id"]


def _bronze(fn):
    """Abre uma conexão (commit/rollback automático) e chama o extractor de src/."""
    season, run_id = _ctx()
    with db.connect() as conn:
        fn(conn, season, run_id)


@task
def preflight():
    """Informativo: loga a disponibilidade das fontes (não bloqueia a DAG)."""
    import requests

    from src.common.http import HEADERS

    season, _ = _ctx()
    for name, url in [
        ("Jolpica", f"{jolpica.BASE}/{season}/constructors.json"),
        ("World Bank", "https://api.worldbank.org/v2/country/BRA?format=json"),
    ]:
        try:
            r = requests.get(url, headers=HEADERS, timeout=10)
            log.info("[PREFLIGHT] %s -> HTTP %s", name, r.status_code)
        except Exception as exc:  # noqa: BLE001
            log.warning("[PREFLIGHT] %s indisponível: %s", name, exc)


@task(task_id="calendar")
def bronze_calendar():
    _bronze(jolpica.ingest_calendar)


@task(task_id="results")
def bronze_results():
    _bronze(jolpica.ingest_results)


@task(task_id="constructors")
def bronze_constructors():
    _bronze(jolpica.ingest_constructors)


@task(task_id="standings")
def bronze_standings():
    _bronze(jolpica.ingest_standings)


@task(task_id="worldbank")
def bronze_worldbank():
    _bronze(worldbank.ingest_indicators)


@task(task_id="sponsors_csv")
def bronze_sponsors():
    _bronze(sponsors.ingest_sponsors)


@dag(
    dag_id="f1_sponsorship_medallion",
    description="Pipeline Medalhão de inteligência de patrocínio F1",
    schedule="0 6 * * 1",        # segundas 06:00 UTC
    start_date=datetime(2025, 1, 1),
    catchup=False,               # sem reprocessar intervalos passados
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"season": Param(int(os.getenv("F1_SEASON", "2026")), type="integer",
                            description="Temporada (backfill)")},
    tags=["f1", "medallion", "final"],
    doc_md=__doc__,
)
def f1_sponsorship_medallion():
    pre = preflight()
    with TaskGroup("bronze") as bronze:
        calendar, results = bronze_calendar(), bronze_results()
        calendar >> results      # results precisa do calendário no Bronze
        bronze_constructors()
        bronze_standings()
        bronze_worldbank()
        bronze_sponsors()
    pre >> bronze


f1_sponsorship_medallion()
