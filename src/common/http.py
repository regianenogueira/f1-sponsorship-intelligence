"""HTTP com User-Agent, rate limit e modo snapshot (demo offline)."""
import json
import logging
import os
import time
from pathlib import Path

import requests

log = logging.getLogger(__name__)
HEADERS = {"User-Agent": "F1SponsorshipIntelligence/1.0 (Academic Data Engineering Project)"}


def _snap_dir() -> Path:
    return Path(os.getenv("DATA_DIR", "/opt/airflow/data")) / "snapshots"


def fetch_json(url: str, snapshot_name: str, timeout: int = 20):
    """
    Modo normal: chama a API; qualquer erro HTTP/timeout PROPAGA (o Airflow faz o retry).
    F1_USE_SNAPSHOT=1: lê o JSON versionado em data/snapshots/ (demo offline / API fora do ar).
    F1_SAVE_SNAPSHOT=1: grava o JSON recebido em data/snapshots/.

    O snapshot NÃO é fallback automático, de propósito: assim o retry do Airflow é exercitado
    de verdade e a falha fica visível. É uma chave manual.
    """
    snap = _snap_dir() / snapshot_name
    if os.getenv("F1_USE_SNAPSHOT") == "1":
        log.warning("MODO SNAPSHOT: lendo %s", snap)
        return json.loads(snap.read_text(encoding="utf-8"))
    resp = requests.get(url, headers=HEADERS, timeout=timeout)
    resp.raise_for_status()
    data = resp.json()
    time.sleep(0.3)  # respeita o rate limit da Jolpica
    if os.getenv("F1_SAVE_SNAPSHOT") == "1":
        try:
            snap.parent.mkdir(parents=True, exist_ok=True)
            snap.write_text(json.dumps(data), encoding="utf-8")
        except PermissionError:  # pasta montada do host sem permissão: não derruba a task
            log.warning("Sem permissão para gravar o snapshot %s (veja o README)", snap)
    return data
