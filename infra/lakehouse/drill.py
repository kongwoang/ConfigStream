"""Prove that equal row counts can conceal a broken change. No search writes."""

import json
import os
import re
from subprocess import CalledProcessError
from uuid import uuid4

from infra.lakehouse.pipeline import PRIVATE, RUNS, tunnel
from infra.lakehouse.quality import validate
from infra.lakehouse.tables import read_inputs, write_tables
from lake.config import LakeConfig


def main():
    os.environ["KUBECONFIG"] = str(PRIVATE / "kubeconfig")
    latest = json.loads((RUNS / "demo-run.json").read_text())
    run_id = latest["run_id"]
    if not re.fullmatch("[a-f0-9]{10}", run_id):
        raise ValueError("Invalid run ID")
    if latest.get("published_asset") != f"demo-{run_id}-router" or latest["status"] != "verified":
        raise ValueError("Run make lakehouse-demo first")
    directory = RUNS / f"demo-{run_id}"
    run = json.loads((directory / "run.json").read_text())
    output = directory / "quality-drill" / uuid4().hex
    output.mkdir(parents=True)
    credentials = json.loads((PRIVATE / "demo-credentials.json").read_text())
    with tunnel("cs-infra", "minio", 9000) as endpoint:
        lake = LakeConfig(
            credentials["MINIO_ROOT_USER"],
            credentials["MINIO_ROOT_PASSWORD"],
            endpoint,
            "cs-owned-k8s",
            f"closure-demo-{run_id}",
        )
        frames = read_inputs(lake, run["stages"][-1])
        diffs = frames["diffs"]
        column = diffs.schema.get_field_index("new_snapshot_id")
        frames["diffs"] = diffs.set_column(column, diffs.field(column), diffs["old_snapshot_id"])
        # Write a fresh warehouse. Never edit the committed input or the published table.
        run["iceberg"].update(write_tables(lake, frames))
        try:
            validate(lake, run, output)
        except CalledProcessError:
            results = json.loads((output / "target/run_results.json").read_text())["results"]
            failed = [r["unique_id"] for r in results if r["status"] == "fail"]
            blocked = any(
                r["unique_id"] == "model.configstream.asset_summary" and r["status"] == "skipped"
                for r in results
            )
            if (
                failed != ["test.configstream.adjacent_versions"]
                or not blocked
                or any(r["status"] == "error" for r in results)
            ):
                raise
            print("PASS  dbt rejected v1 → v1 with unchanged counts. Published history intact.")
            return
        raise RuntimeError("dbt accepted an invalid pair")


if __name__ == "__main__":
    main()
