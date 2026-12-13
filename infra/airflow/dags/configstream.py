"""One recovery run, one data lineage from Kafka through the live HTTP gateway."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

with DAG(
    "configstream",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"copies": Param(100, type="integer", minimum=1, maximum=1000)},
    default_args={
        "cwd": str(Path(__file__).resolve().parents[3]),
        "append_env": True,
        "retry_delay": timedelta(seconds=10),
    },
) as dag:
    recovery = BashOperator(
        task_id="kafka_spark_recovery",
        bash_command=".venv/bin/python infra/k8s/scripts/demo.py --pause-search --airflow "
        '--copies "$COPIES"',
        env={"COPIES": "{{ params.copies }}"},
    )

    def task(name, stage):
        return BashOperator(
            task_id=name,
            bash_command=f'.tools/lakehouse/bin/python -m infra.lakehouse.pipeline {stage} "$RUN"',
            env={
                "RUN": "{{ ti.xcom_pull(task_ids='kafka_spark_recovery') }}",
                "PYTHONPATH": "infra/k8s/scripts:src",
            },
            do_xcom_push=False,
            retries=1,
        )

    silver = task("iceberg_and_duckdb", "iceberg")
    gold = task("trino_dbt_build", "dbt")
    search = task("publish_elasticsearch", "index")
    verify = task("verify_dashboard", "dashboard")
    recovery >> silver >> gold >> search >> verify
