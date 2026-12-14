"""Publish only counters from this Airflow run. The verified mart stays separate."""

import json
import os
from time import time


def progress(directory, stage, **counts):
    dag_run = os.getenv("AIRFLOW_CTX_DAG_RUN_ID")
    if not dag_run:
        return
    path = directory.parent / "rpki-live.json"
    current = json.loads(path.read_text()) if path.exists() else {}
    run_id = directory.name.removeprefix("demo-")
    if current.get("run_id") != run_id or current.get("airflow_run") != dag_run:
        current = dict(run_id=run_id, airflow_run=dag_run)
    current.update(stage=stage, timestamp=time(), **counts)
    temp = directory / "progress.tmp"
    temp.write_text(json.dumps(current))
    temp.replace(path)
