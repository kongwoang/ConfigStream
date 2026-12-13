"""Run two engines in sequence so their JVMs do not compete for memory."""

from datetime import UTC, datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    "terrads_history",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "cwd": str(Path(__file__).resolve().parents[3]),
        "env": {"TERRADS_OUTPUT": ".cache/airflow/results/{{ ts_nodash }}"},
        "append_env": True,
        "do_xcom_push": False,
    },
) as dag:
    profile = BashOperator(task_id="spark_profiles", bash_command="make terrads-analytics")
    verify = BashOperator(task_id="trino_check", bash_command="make trino-check")
    profile >> verify
