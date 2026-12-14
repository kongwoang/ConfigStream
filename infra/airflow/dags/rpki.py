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
    description="Spark writes Bronze, Silver and Gold on MinIO. Trino and dbt verify the mart.",
    doc_md="""
### Why two tasks for three layers?

1. **kafka_spark_k3s** submits one Spark application. Bronze keeps every Kafka delivery.
   Silver checks chunk hashes, removes retries and expands rows.
   Gold groups permissions by the days they appear.
2. **iceberg_trino_dbt** reads the run ID from XCom and registers those Parquet files
   as Iceberg tables. A temporary Trino pod runs the SQL compiled by dbt.
   Only verified daily totals reach the dashboard.

Open the first task's **XCom** tab. Its return value identifies the MinIO prefix
`closure-demo-<id>/`. During SQL, use `make rpki-layers` to check the stored row counts.
After success, use `make rpki-show` to compare the verified result with the dashboard.
""",
    catchup=False,
    max_active_runs=1,
    params={
        "limit": Param(500, type="integer", enum=[500, 1000, 2000]),
        "lose_executor": Param(False, type="boolean", description="Remove one executor in batch 1"),
    },
    default_args=dict(cwd=str(Path(__file__).resolve().parents[3]), append_env=True),
) as dag:
    replay = BashOperator(
        task_id="kafka_spark_k3s",
        doc_md="Spark on K3s writes **Bronze → Silver → Gold** to MinIO and returns the run ID.",
        bash_command=f'.venv/bin/python {ENTRY} --limit "$LIMIT"',
        env={
            "LIMIT": "{{ params.limit }}",
            "RPKI_LOSE_EXECUTOR": "{{ params.lose_executor | lower }}",
            "PYTHONPATH": "infra/k8s/scripts:src",
        },
    )
    publish = BashOperator(
        task_id="iceberg_trino_dbt",
        doc_md="Register the three layers in Iceberg. Check the dbt mart before publication.",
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
