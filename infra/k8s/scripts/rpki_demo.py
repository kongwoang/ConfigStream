"""Stage verified public inputs, run the native K3s job and publish only checked totals."""

import argparse
import json
import os
import re
import subprocess
from hashlib import sha256
from pathlib import Path
from time import time
from uuid import uuid4

from infra.airflow.progress import progress
from infra.k8s.scripts.cluster import (
    PROCESSING,
    RUNS,
    dedicated_cluster,
    get,
    kubectl,
    minio,
    monitor,
    prepare,
    serving_capacity,
)
from infra.k8s.scripts.safety import validate_live_campaign
from infra.k8s.scripts.submit import submit
from lake.client import s3_client

SOURCE = Path("workloads/results/dataset-feasibility/rpki.json")


def cluster(limit, load=False, *, scale=None):
    run_id = uuid4().hex[:10]
    drill = not load and os.getenv("RPKI_LOSE_EXECUTOR") == "true"
    with monitor(run_id) as directory:
        if not load:
            progress(directory, "source")
        with minio(run_id) as lake:
            stage(lake)
        if not load:
            progress(directory, "kafka", archives=14)
        with serving_capacity(True):
            source = prepare(run_id, rpki_limit=limit, lose_executor=drill, load=load)
            result = (
                load_trial(run_id, directory, scale) if load else replay(run_id, directory, drill)
            )
        validate_live_campaign(directory)
        result.update(source=source, limit=limit)
        name = "load.json" if load else "rpki.json"
        (directory / name).write_text(json.dumps(result, indent=2))
    if not load:
        print(run_id)  # BashOperator returns the last line through XCom.


def replay(run_id, directory, drill):
    """Task 1. Seed Kafka, write all three layers, then reconcile the replay."""
    seed = submit(run_id, directory, "seed", "kafka")
    progress(directory, "bronze", messages=seed["messages"], read=0)
    backlog(directory, seed["messages"])
    try:
        spark = submit(
            run_id,
            directory,
            "stream",
            "rpki",
            observe=lambda: observe(directory, run_id, seed["messages"], drill),
        )
        if seed["rows"] != spark["silver"] or seed["messages"] != spark["offsets"]:
            raise ValueError("RPKI replay lost records")
    except BaseException:
        backlog(directory, None)
        raise
    backlog(directory, 0)
    result = dict(seed=seed, spark=spark)
    if drill:
        result["recovery"] = executor_recovery(directory, spark)
    report_spark(directory, result)
    return result


def mart(run_id):
    from infra.lakehouse.rpki import build

    if not re.fullmatch("[a-f0-9]{10}", run_id):
        raise ValueError("Invalid run ID")
    directory = RUNS / f"demo-{run_id}"
    progress(directory, "iceberg")
    result = json.loads((directory / "rpki.json").read_text())
    with minio(run_id) as lake:
        verified = build(lake, directory, result, run_id=run_id)
    temporary = directory / "rpki.tmp"
    temporary.write_text(json.dumps(verified, indent=2) + "\n")
    temporary.replace(RUNS / "rpki-run.json")
    print(f"Run {run_id} | Trino {verified['query_id']} | {verified['tests']} dbt tests passed")
    print("Verified 14 RPKI daily balances and published Trino mart")


def load_trial(run_id, directory, scale):
    """The paced producer and Bronze consumer share one streaming job."""
    try:
        result = submit(
            run_id,
            directory,
            "stream",
            "load",
            observe=lambda: observe(directory, run_id, None, False),
            scale=scale,
        )
        if scale and len(result["executors"]) != scale:
            raise RuntimeError("Unexpected executor count during scaling trial")
        return result
    finally:
        backlog(directory, None)


def stage(lake):
    client = s3_client(lake)
    archives = json.loads(SOURCE.read_text())["artifacts"]
    if len(archives) != 14:
        raise ValueError("Expected 14 RPKI days")
    for day, item in enumerate(archives, 1):
        data = (Path(".cache/phase13") / item["file"]).read_bytes()
        if sha256(data).hexdigest() != item["sha256"]:
            raise ValueError(f"Source mismatch on day {day}")
        client.put_object(Bucket=lake.bucket, Key=lake.object_key(f"source/{day}.xz"), Body=data)


def backlog(directory, pending):
    file = directory / "pending.tmp"
    file.write_text(json.dumps(dict(pending=pending, timestamp=time())))
    file.replace(RUNS / "rpki-progress.json")


def interrupt_executor(run_id, directory):
    """Delete only the executor that signals a running task in this isolated replay."""
    marker = directory / "lost-executor.json"
    if marker.exists():
        return
    labels = f"configstream-owned=phase20k,demo-run={run_id},demo-stage=stream,spark-role=executor"
    pods = get("pods", "-n", PROCESSING, "-l", labels)["items"]
    if len(pods) != 1 or pods[0]["status"]["phase"] != "Running":
        return
    meta = pods[0]["metadata"]
    name = meta["name"]
    log = kubectl("logs", "-n", PROCESSING, name, "--tail=60")
    if "RPKI_BRONZE_ATTEMPT 0" not in log:
        return
    marker.write_text(json.dumps(dict(pod=name, uid=meta["uid"], time=time())))
    print(f"Removing {name} during Bronze batch 1", flush=True)
    kubectl("delete", "-n", PROCESSING, "pod", name, "--grace-period=1", "--wait=false")


def observe(directory, run_id, total, drill):
    try:
        pods = get("pods", "-n", PROCESSING, "-l", f"demo-run={run_id},spark-role=driver")["items"]
        if len(pods) != 1 or pods[0]["status"]["phase"] not in ("Running", "Succeeded"):
            return
        log = kubectl(
            "logs", "-n", PROCESSING, pods[0]["metadata"]["name"], "--tail=150", timeout=4
        )
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
        return
    if total is None:
        lag = re.findall(r"^RPKI_LAG (\d+)$", log, re.MULTILINE)
        if lag:
            backlog(directory, int(lag[-1]))
        return
    if drill:
        interrupt_executor(run_id, directory)
    read = re.findall(r"^RPKI_READ (\d+)$", log, re.MULTILINE)
    if read:
        done = int(read[-1])
        backlog(directory, total - done)
        silver = re.findall(r"^RPKI_SILVER (\d+)$", log, re.MULTILINE)
        stage = "gold" if silver else "silver" if done == total else "bronze"
        progress(
            directory,
            stage,
            read=done,
            silver=int(silver[-1]) if silver else None,
            interrupted=(directory / "lost-executor.json").exists(),
        )


def executor_recovery(directory, spark):
    lost = json.loads((directory / "lost-executor.json").read_text())
    replacements = [p for p in spark["executors"] if p != lost["pod"]]
    if len(replacements) != 1:
        raise RuntimeError("Expected one replacement executor")
    return dict(lost=lost, replacement=replacements[0])


def report_spark(directory, result):
    seed, spark = result["seed"], result["spark"]
    print(f"Bronze: {spark['offsets']:,} Kafka offsets, including {seed['retries']} retries")
    print(f"Silver: {spark['silver']:,} daily rows | Gold: {spark['gold']:,} permissions")
    progress(
        directory,
        "restoring",
        read=spark["offsets"],
        silver=spark["silver"],
        gold=spark["gold"],
        replacement=result.get("recovery", {}).get("replacement"),
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, choices=(500, 1000, 2000))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--mart")
    mode.add_argument("--load", action="store_true")
    mode.add_argument("--scale", type=int, choices=(1, 2), help="Executors for 800 msg/s bursts")
    args = parser.parse_args()
    dedicated_cluster()
    if args.mart:
        mart(args.mart)
    else:
        limit = args.limit or (2000 if args.scale else 500)
        cluster(limit, load=args.load or bool(args.scale), scale=args.scale)
