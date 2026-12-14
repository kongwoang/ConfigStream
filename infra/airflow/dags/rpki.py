"""The source archive stays in the lake. Only the run ID crosses task boundaries."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

ENTRY = "-m infra.k8s.scripts.rpki_demo"

with DAG(
    "rpki_history",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"limit": Param(500, type="integer", enum=[500, 1000, 2000])},
    default_args=dict(cwd=str(Path(__file__).resolve().parents[3]), append_env=True),
) as dag:
    replay = BashOperator(
        task_id="kafka_spark_k3s",
        bash_command=f'.venv/bin/python {ENTRY} --limit "$LIMIT"',
        env={"LIMIT": "{{ params.limit }}", "PYTHONPATH": "infra/k8s/scripts:src"},
    )
    publish = BashOperator(
        task_id="iceberg_trino_dbt",
        bash_command=f'.tools/lakehouse/bin/python {ENTRY} --mart "$RUN"',
        env={
            "RUN": "{{ ti.xcom_pull(task_ids='kafka_spark_k3s') }}",
            "PYTHONPATH": "infra/k8s/scripts:src",
        },
        do_xcom_push=False,
        retries=1,
        retry_delay=timedelta(seconds=10),
    )
    replay >> publish
