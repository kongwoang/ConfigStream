"""Run an isolated Kafka → Spark → MinIO recovery exercise on the teaching K3s node."""

import argparse
import json
import os
from datetime import UTC, datetime
from uuid import uuid4

from infra.k8s.scripts.cluster import dedicated_cluster, monitor, prepare, serving_capacity
from infra.k8s.scripts.safety import validate_live_campaign
from infra.k8s.scripts.submit import IMAGE, submit

STAGES = {"seed": "kafka", "fail-stream": "after_commit", "stream": "stream", "batch": "verified"}


def verify(results, copies):
    seed, fault, stream, batch = results
    commit = batch["commit"]
    if not (
        seed["acknowledged"] == batch["raw_rows"] == batch["offsets"] == 3 * copies
        and fault["counts"]
        == commit["counts"]
        == {"raw_snapshot": 3 * copies, "accepted": 2, "normalized_snapshot": 2, "config_diff": 1}
        and seed["distinct_versions"] == batch["snapshots"] == 2
        and batch["adjacent_diffs"] == batch["changed"] == 1
        and batch["exact_projection"] == "PASS"
        and fault["query_id"] == stream["query_id"] == batch["query_id"] == commit["query_id"]
        and fault["batch_id"] == commit["batch_id"] == 0
        and fault["manifest_sha256"] == commit["manifest_sha256"]
        and fault["checkpoint_ack"] is False
        and commit["checkpoint_ack"] is True
        and stream["master"].startswith("k8s://")
        and batch["master"].startswith("k8s://")
    ):
        raise RuntimeError("Invalid recovery evidence")


def publish(directory, run, status):
    """Expose only the current rehearsal's counters and identities to the local UI."""
    if status == "failed":
        run["failed_at"] = run.get("status", "preparing")
    else:
        run.pop("failed_at", None)
    run.update(status=status, updated_at=datetime.now(UTC).isoformat())
    data = json.dumps(run, indent=2)
    (directory / "run.json").write_text(data)
    temporary = directory / "display.tmp"
    # Serve only stage evidence. Keep MinIO paths and row payloads off the local UI.
    display = run.copy()
    for name, fields in (
        ("iceberg", ("history",)),
        ("quality", ("tests_passed", "asset_id", "query_id")),
    ):
        if name in run:
            display[name] = {key: run[name][key] for key in fields}
    temporary.write_text(json.dumps(display))
    temporary.replace(directory.parent / "demo-run.json")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--copies", type=int, choices=range(1, 1001), metavar="1..1000", default=10)
    parser.add_argument(
        "--pause-search",
        action="store_true",
        help="Temporarily scale local Elasticsearch down and restore it on exit",
    )
    parser.add_argument("--airflow", action="store_true", help="Return run ID via XCom")
    args = parser.parse_args()
    dedicated_cluster()
    run_id = uuid4().hex[:10]
    run = dict(run_id=run_id, runtime=IMAGE, stages=[], airflow=args.airflow)
    if dag_run := os.getenv("AIRFLOW_CTX_DAG_RUN_ID"):
        run["airflow_run"] = dag_run
    with monitor(run_id) as directory:
        publish(directory, run, "preparing")
        try:
            with serving_capacity(args.pause_search):
                run["source_sha256"] = prepare(run_id, args.copies)
                for mode, stage in STAGES.items():
                    publish(directory, run, mode)
                    run["stages"].append(submit(run_id, directory, mode, stage))
                verify(run["stages"], args.copies)
                publish(directory, run, "restoring")
            validate_live_campaign(directory)
        except BaseException:
            publish(directory, run, "failed")
            raise
        publish(directory, run, "iceberg" if args.airflow else "verified")
        print(f"PASS  {3 * args.copies} deliveries → 2 versions → 1 diff. Recovery verified.")

        if args.airflow:
            print(run_id)


if __name__ == "__main__":
    main()
