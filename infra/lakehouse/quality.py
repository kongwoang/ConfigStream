"""Run dbt against Trino's Iceberg connector and reconcile the live S3 tables."""

import json
import os
import subprocess
import tempfile
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from infra.lakehouse.tables import OFFSETS
from infra.trino.check import query, run
from search.mappings import FIELDS


def dbt_build(output, endpoint, source="silver", minimum=9):
    project = Path("infra/lakehouse/dbt")
    env = {
        **os.environ,
        "TRINO_PORT": endpoint.rsplit(":", 1)[1],
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "DBT_LOG_PATH": str(output.resolve()),
    }
    target = (output / "target").resolve()
    subprocess.run(
        [
            ".tools/lakehouse/bin/dbt",
            "build",
            "--select",
            f"source:{source}+",
            "--project-dir",
            project,
            "--profiles-dir",
            project,
            "--target-path",
            target,
            "--no-partial-parse",
        ],
        env=env,
        check=True,
    )
    results = json.loads((target / "run_results.json").read_text())["results"]
    tests = [r for r in results if r["unique_id"].startswith("test.")]
    if len(tests) < minimum or any(r["status"] != "pass" for r in tests):
        raise RuntimeError("Incomplete dbt build")
    return len(tests)


def register(sql, lake, locations):
    base = f"s3://{lake.bucket}/{lake.prefix}/"
    gold = base + "marts/" + uuid4().hex
    sql(f"CREATE SCHEMA iceberg.lab WITH (location = '{gold}')")
    for name in locations:
        if name not in {"deliveries", "snapshots", "diffs", "bronze", "silver", "gold"}:
            raise ValueError("Unexpected Iceberg table")
        location, metadata = locations[name].rsplit("/metadata/", 1)
        if not location.startswith(base) or "'" in location + metadata:
            raise ValueError("Unexpected Iceberg location")
        sql(f"CALL iceberg.system.register_table('lab','{name}','{location}','{metadata}')")
    return gold


def validate(lake, evidence, directory):
    iceberg = evidence["iceberg"]
    asset = evidence["stages"][-1]["asset_id"]

    def inspect(output, endpoint):
        def sql(statement):
            return query(endpoint, statement)[1]

        gold = register(sql, lake, iceberg["metadata"])
        first = int(iceberg["history"]["first_snapshot"])
        if sql(f"SELECT version FROM iceberg.lab.snapshots FOR VERSION AS OF {first}") != [[1]]:
            raise ValueError("Trino time travel failed")
        started = perf_counter()
        offsets = sql(OFFSETS.replace("FROM deliveries", "FROM iceberg.lab.deliveries"))
        seconds = round(perf_counter() - started, 4)
        if offsets != [iceberg["offset_check"]]:
            raise ValueError("Trino and DuckDB disagree on delivery history")
        passed = dbt_build(output, endpoint)
        qid, summary = query(endpoint, "SELECT * FROM iceberg.lab.asset_summary")
        if summary != [[asset, 2, 2, 1, 1]]:
            raise ValueError(f"Gold summary disagrees with Spark: {summary}")
        result = dict(
            asset_id=asset,
            tests_passed=passed,
            summary=summary[0],
            query_id=qid,
            trino_seconds=seconds,
            gold=gold,
        )
        for kind in ("snapshots", "diffs"):
            columns = FIELDS[kind]
            rows = sql(f"SELECT {', '.join(columns)} FROM iceberg.lab.{kind} ORDER BY 1")
            if any(row[columns.index("asset_id")] != asset for row in rows):
                raise ValueError("Wrong asset")
            result[kind] = [dict(zip(columns, row, strict=True)) for row in rows]
        return result

    with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
        return run(directory, Path(tmp), lake=lake, validate=inspect)
