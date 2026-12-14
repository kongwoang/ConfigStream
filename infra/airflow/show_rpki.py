"""Inspect Spark output during the SQL task or verify a completed Airflow run."""

import argparse
import json
import os
import re
import sqlite3
from contextlib import closing
from pathlib import Path
from urllib.parse import urlencode

DB = Path(".cache/airflow/airflow.db")
GRAPH = "http://127.0.0.1:18080/dags/rpki_history/grid?"


def selected_run(db, name=None, *, live=False):
    state = "running" if live else "success"
    with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
        row = conn.execute(
            """
            SELECT d.run_id, x.value FROM dag_run d JOIN xcom x USING (dag_id, run_id)
            WHERE d.dag_id='rpki_history' AND d.state=:state
              AND x.task_id='kafka_spark_k3s' AND x.key='return_value'
              AND (:name IS NULL OR d.run_id=:name)
            ORDER BY d.end_date DESC LIMIT 1
            """,
            {"name": name, "state": state},
        ).fetchone()
    if not row:
        if live:
            raise ValueError("Wait for kafka_spark_k3s to finish, or use make rpki-show after SQL")
        raise ValueError("No successful rpki_history run with an XCom result")
    run = json.loads(row[1])
    if not isinstance(run, str) or not re.fullmatch("[0-9a-f]{10}", run):
        raise ValueError("Unexpected run ID in XCom")
    return row[0], run


def inspect_layers(lake, mart):
    from pyarrow import fs, parquet

    store = fs.S3FileSystem(
        endpoint_override=lake.endpoint,
        scheme="http",
        region=lake.region,
        access_key=lake.access_key,
        secret_key=lake.secret_key,
    )
    root = f"{lake.bucket}/{lake.prefix}"
    print(f"MinIO   s3://{root}/")
    layers = [
        ("bronze", "messages", "Kafka deliveries"),
        ("silver", "silver", "daily observations"),
        ("gold", "gold", "distinct permissions"),
    ]
    for layer, field, unit in layers:
        files = store.get_file_info(fs.FileSelector(f"{root}/{layer}", recursive=True))
        parts = [f.path for f in files if f.path.endswith(".parquet")]
        rows = sum(parquet.read_metadata(p, filesystem=store).num_rows for p in parts)
        if not parts or rows != mart[field]:
            raise ValueError(f"{layer} has {rows} rows, expected {mart[field]}")
        print(f"  {layer + '/':9} {len(parts):2} Parquet files   {rows:>10,} {unit}")


def main():
    from infra.k8s.scripts.cluster import RUNS, dedicated_cluster, minio

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--live", action="store_true", help="Read Spark output while SQL runs")
    live = parser.parse_args().live
    dag, run = selected_run(DB, os.getenv("RPKI_RUN"), live=live)
    print(GRAPH + urlencode(dict(dag_run_id=dag, tab="graph")))
    print(f"Airflow  {dag}   {'running, mart still unverified' if live else 'success'}")
    print(f"  kafka_spark_k3s  ->  XCom {run}  ->  iceberg_trino_dbt")
    directory = RUNS / f"demo-{run}"
    dedicated_cluster()
    if live:
        spark = json.loads((directory / "rpki.json").read_text())["spark"]
        with minio(run) as lake:
            inspect_layers(lake, dict(messages=spark["offsets"], **spark))
        return
    mart = json.loads((directory / "mart.json").read_text())
    if mart.get("airflow_run", dag) != dag:
        raise ValueError("Saved mart belongs to a different Airflow run")
    with minio(run) as lake:
        inspect_layers(lake, mart)
    print(f"Silver  excluded {mart['retries']} retries before expanding chunks into rows")
    if "pod" in mart:
        print(f"K3s     {mart['pod']}   temporary SQL server")
    print(f"Trino   {mart['query_id']}   {len(mart['daily'])} days   {mart['tests']} dbt tests")
    current = RUNS / "rpki-run.json"
    if current.exists() and json.loads(current.read_text()) == mart:
        print("Matches the current dashboard export   http://127.0.0.1:13000/rpki/")
    else:
        print("Historical run. The current export is different or unavailable.")


if __name__ == "__main__":
    main()
