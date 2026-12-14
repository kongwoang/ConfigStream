"""Publish the RPKI chart from an actual dbt table after independent checks."""

import json
import os
import re
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa

from infra.airflow.progress import progress
from infra.lakehouse.quality import dbt_build, register
from infra.lakehouse.tables import create_catalog
from infra.trino.check import query
from infra.trino.cluster import run
from lake.client import s3_client

ORACLE = Path("workloads/results/milestone/rpki-oracle.json")
MART = "iceberg.lab.rpki_daily"


def build(lake, directory, result, *, run_id):
    """Task 2. Attach the Spark files, verify the SQL mart, then save the dashboard data."""
    spark, seed = result["spark"], result["seed"]
    pending, batches = seed["messages"], []
    for batch in spark["batches"]:
        pending -= batch["messages"]
        batches.append({**batch, "pending": pending})
    if pending != 0:
        raise ValueError("Unaccounted Kafka messages")

    metadata = iceberg(lake)
    progress(directory, "trino", tables=len(metadata))

    def inspect(output, endpoint):
        return verify_mart(output, endpoint, lake, metadata, spark)

    report = run(directory, inspect)
    report.update(
        run_id=run_id,
        verified_at=datetime.now(UTC).isoformat(),
        messages=seed["messages"],
        retries=seed["retries"],
        silver=spark["silver"],
        gold=spark["gold"],
        limit=result["limit"],
        batches=batches,
        spark_seconds=spark["seconds"],
    )
    if "AIRFLOW_CTX_DAG_RUN_ID" in os.environ:
        report["airflow_run"] = os.environ["AIRFLOW_CTX_DAG_RUN_ID"]
    progress(directory, "publish", tests=report["tests"])
    (directory / "mart.json").write_text(json.dumps(report, indent=2) + "\n")
    (directory / "metadata.json").write_text(json.dumps(metadata))
    return report


def verify_mart(output, endpoint, lake, metadata, spark):
    def sql(statement):
        return query(endpoint, statement)[1]

    register(sql, lake, metadata)
    for layer, metric in (("bronze", "offsets"), ("silver", "silver"), ("gold", "gold")):
        if sql(f"SELECT count(*) FROM iceberg.lab.{layer}") != [[spark[metric]]]:
            raise ValueError(f"Iceberg {layer} count disagrees with Spark")

    passed = dbt_build(output, endpoint, "rpki", minimum=5)
    query_id, rows = query(endpoint, f"SELECT * FROM {MART} ORDER BY day_id")
    fields = ("day", "active", "added", "removed")
    daily = [dict(zip(fields, row, strict=True)) for row in rows]
    total = sum(d["active"] for d in daily)
    if daily != json.loads(ORACLE.read_text()) or total != spark["silver"]:
        raise ValueError("Trino and SQLite daily balances disagree")
    return dict(query_id=query_id, tests=passed, daily=daily, rollback=rollback(sql, rows))


def iceberg(lake):
    """Attach immutable Spark files without copying 5M records to the host."""
    catalog = create_catalog(lake)
    client = s3_client(lake)
    schemas = {
        "bronze": "topic string,kafka_partition int32,kafka_offset int64,chunk string,body string",
        "silver": "day_id int32,asn int64,prefix string,max_length int32",
        "gold": "asn int64,prefix string,max_length int32,day_mask int32",
    }
    metadata = {}
    for name, fields in schemas.items():
        prefix = lake.object_key(name + "/")
        objects = client.list_objects_v2(Bucket=lake.bucket, Prefix=prefix)
        files = [
            f"s3://{lake.bucket}/{obj['Key']}"
            for obj in objects.get("Contents", [])
            if re.fullmatch(r"(?:part-\d+/)?part-[^/]+[.]parquet", obj["Key"][len(prefix) :])
        ]
        if not files or objects["IsTruncated"]:
            raise ValueError(f"Incomplete {name} inventory")
        schema = pa.schema([tuple(field.split()) for field in fields.split(",")])
        table = catalog.create_table(f"lab.{name}", schema=schema)
        table.add_files(file_paths=files)
        metadata[name] = table.metadata_location
    return metadata


def rollback(sql, rows):
    """Poison a scratch copy only. Check the exact rows both before and after rollback."""
    scratch = "iceberg.lab.drill"
    sql(f"CREATE TABLE {scratch} AS SELECT * FROM {MART}")
    version = int(sql('SELECT snapshot_id FROM iceberg.lab."drill$snapshots"')[0][0])
    sql(f"INSERT INTO {scratch} SELECT * FROM {MART} WHERE day_id = 1")
    if sql(f"SELECT count(*) FROM {scratch}") != [[len(rows) + 1]]:
        raise ValueError("Duplicate injection failed")
    if sql(f"SELECT * FROM {scratch} FOR VERSION AS OF {version} ORDER BY day_id") != rows:
        raise ValueError("Time travel failed")
    sql(f"ALTER TABLE {scratch} EXECUTE rollback_to_snapshot({version})")
    if sql(f"SELECT * FROM {scratch} ORDER BY day_id") != rows:
        raise ValueError("Rollback did not restore daily values")
    return [len(rows), len(rows) + 1, len(rows)]
