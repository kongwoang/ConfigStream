"""Run an isolated Kafka → Spark → MinIO recovery exercise on the teaching K3s node."""

import argparse
import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from time import monotonic, sleep
from uuid import uuid4

from bootstrap import PRIVATE, ROOT, VM
from demo_cluster import PROCESSING, SCRIPTS, get, kubectl, monitor, prepare, serving_capacity
from safety import validate_live_campaign

STAGES = {"seed": "kafka", "fail-stream": "after_commit", "stream": "stream", "batch": "verified"}


def stage_result(log, stage):
    messages = [
        json.loads(line.removeprefix("CONFIGSTREAM "))
        for line in log.splitlines()
        if line.startswith("CONFIGSTREAM ")
    ]
    matches = [message for message in messages if message.get("stage") == stage]
    if len(matches) != 1:
        raise RuntimeError(f"Expected one {stage} result, observed {len(matches)}")
    return matches[0]


def submit(run_id, image, directory, mode, stage, *, observe=None, scale=None):
    validate_live_campaign(directory)
    name = f"cs-demo-{run_id}"
    print(f"Submitting {mode} on {VM}", flush=True)
    started = monotonic()
    subprocess.run(
        [
            sys.executable,
            str(SCRIPTS / "submit.py"),
            mode,
            "--run-id",
            run_id,
            "--image",
            image,
            "--environment",
            name + "-env",
            "--demo-code",
            name,
            "--campaign-directory",
            str(directory),
            *(["--scale", str(scale)] if scale else []),
        ],
        check=True,
    )
    job = f"cs-{mode}-{run_id}"
    while True:
        validate_live_campaign(directory)
        status = get("job", job, "-n", PROCESSING)["status"]
        terminal = {c["type"] for c in status.get("conditions", []) if c["status"] == "True"}
        if terminal & {"Complete", "Failed"}:
            break
        if observe:
            observe()
        if monotonic() - started > 930:
            raise TimeoutError(job)
        sleep(1 if observe else 4)
    return read_stage(directory, run_id, mode, job, stage, terminal, started)


def read_stage(directory, run_id, mode, job, stage, terminal, started):
    if mode == "seed":
        resource = "job/" + job
        pods = []
    else:
        pods = get("pods", "-n", PROCESSING, "-l", f"demo-run={run_id},demo-stage={mode}")["items"]
        drivers = [p for p in pods if p["metadata"]["labels"]["spark-role"] == "driver"]
        if len(drivers) != 1:
            raise RuntimeError(f"Inspect launcher logs for {job}, no unique Spark driver")
        resource = "pod/" + drivers[0]["metadata"]["name"]
    log = kubectl("logs", "-n", PROCESSING, resource)
    (directory / f"{mode}.log").write_text(log)
    expected_failure = mode == "fail-stream"
    result = stage_result(log, stage)
    # The spark-submit launcher can exit zero even when its driver has failed.
    # Check the native driver's terminal state and the precise fault below.
    if not expected_failure and "Complete" not in terminal:
        raise RuntimeError(f"Unexpected Job outcome {terminal}")
    result["launcher"] = "Complete" if "Complete" in terminal else "Failed"
    if pods:
        driver = drivers[0]
        selector = driver["metadata"]["labels"]["spark-app-selector"]
        executors = [
            p
            for p in pods
            if p["metadata"]["labels"]["spark-role"] == "executor"
            and p["metadata"]["labels"]["spark-app-selector"] == selector
        ]
        if not executors or driver["status"]["phase"] != (
            "Failed" if expected_failure else "Succeeded"
        ):
            raise RuntimeError(f"Unexpected driver/executor outcome for {job}")
        if expected_failure and "Owned commit-before-checkpoint interruption" not in log:
            raise RuntimeError("Spark failed for a reason other than the injected interruption")
        result.update(
            driver_phase=driver["status"]["phase"],
            driver=driver["metadata"]["name"],
            executors=[p["metadata"]["name"] for p in executors],
        )
    result["seconds"] = round(monotonic() - started, 2)
    print(json.dumps(result, sort_keys=True), flush=True)
    return result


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


def dedicated_cluster():
    os.environ["KUBECONFIG"] = str(PRIVATE / "kubeconfig")
    os.environ["PATH"] = str(ROOT / ".tools/lima/bin") + os.pathsep + os.environ["PATH"]
    nodes = get("nodes")["items"]
    if [node["metadata"]["name"] for node in nodes] != [VM]:
        raise RuntimeError("Run only on the dedicated ConfigStream K3s node")
    kubectl("wait", "node/" + VM, "--for=condition=Ready", "--timeout=20s")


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
    versions = json.loads((ROOT / "infra/k8s/versions.json").read_text())
    image = "configstream-k8s:" + versions["accepted_application_source_sha"]
    run = dict(run_id=run_id, runtime=image, stages=[], airflow=args.airflow)
    with monitor(run_id) as directory:
        publish(directory, run, "preparing")
        try:
            with serving_capacity(args.pause_search):
                run["source_sha256"] = prepare(run_id, args.copies)
                for mode, stage in STAGES.items():
                    publish(directory, run, mode)
                    run["stages"].append(submit(run_id, image, directory, mode, stage))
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
