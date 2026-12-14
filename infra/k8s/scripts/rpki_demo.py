"""Stage verified public inputs, run the native K3s job and publish only checked totals."""

import argparse
import json
import os
import re
import subprocess
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from time import time
from uuid import uuid4

from demo import dedicated_cluster, submit
from demo_cluster import PROCESSING, get, kubectl, monitor, prepare, serving_capacity
from safety import validate_live_campaign

from infra.lakehouse.pipeline import PRIVATE, RUNS, tunnel
from lake.client import s3_client
from lake.config import LakeConfig

SOURCE = Path("workloads/results/dataset-feasibility/rpki.json")


@contextmanager
def minio(run_id):
    credentials = json.loads((PRIVATE / "demo-credentials.json").read_text())
    with tunnel("cs-infra", "minio", 9000) as endpoint:
        yield LakeConfig(
            credentials["MINIO_ROOT_USER"],
            credentials["MINIO_ROOT_PASSWORD"],
            endpoint,
            "cs-owned-k8s",
            "closure-demo-" + run_id,
        )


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
    backlog(directory, total - int(read[-1]) if read else total)


def cluster(limit, load=False, *, scale=None):
    drill = not load and os.getenv("RPKI_LOSE_EXECUTOR") == "true"
    run_id = uuid4().hex[:10]
    versions = json.loads(Path("infra/k8s/versions.json").read_text())
    image = "configstream-k8s:" + versions["accepted_application_source_sha"]
    with monitor(run_id) as directory:
        with minio(run_id) as lake:
            stage(lake)
        with serving_capacity(True):
            source = prepare(run_id, 1, rpki_limit=limit, lose_executor=drill, load=load)
            if load:
                try:
                    result = submit(
                        run_id,
                        image,
                        directory,
                        "stream",
                        "load",
                        observe=lambda: observe(directory, run_id, None, False),
                        scale=scale,
                    )
                    validate_live_campaign(directory)
                    if scale and len(result["executors"]) != scale:
                        raise RuntimeError("Unexpected executor count during scaling trial")
                    result.update(source=source, limit=limit)
                    (directory / "load.json").write_text(json.dumps(result, indent=2))
                finally:
                    backlog(directory, None)
                return
            seed = submit(run_id, image, directory, "seed", "kafka")
            backlog(directory, seed["messages"])
            try:
                spark = submit(
                    run_id,
                    image,
                    directory,
                    "stream",
                    "rpki",
                    observe=lambda: observe(directory, run_id, seed["messages"], drill),
                )
            except BaseException:
                backlog(directory, None)
                raise
            backlog(directory, 0)
        validate_live_campaign(directory)
        if seed["rows"] != spark["silver"] or seed["messages"] != spark["offsets"]:
            raise ValueError("RPKI replay lost records")
        result = dict(limit=limit, source=source, seed=seed, spark=spark)
        if drill:
            lost = json.loads((directory / "lost-executor.json").read_text())
            replacements = [p for p in spark["executors"] if p != lost["pod"]]
            if len(replacements) != 1:
                raise RuntimeError("Expected one replacement executor")
            result["recovery"] = dict(lost=lost, replacement=replacements[0])
        (directory / "rpki.json").write_text(json.dumps(result, indent=2))
    print(f"Bronze: {spark['offsets']:,} Kafka offsets, including {seed['retries']} retries")
    print(f"Silver: {spark['silver']:,} daily rows | Gold: {spark['gold']:,} permissions")
    print(run_id)  # BashOperator returns the last line through XCom.


def mart(run_id):
    from infra.lakehouse.rpki import build

    if not re.fullmatch("[a-f0-9]{10}", run_id):
        raise ValueError("Invalid run ID")
    directory = RUNS / f"demo-{run_id}"
    result = json.loads((directory / "rpki.json").read_text())
    with minio(run_id) as lake:
        verified = build(lake, directory, result)
    temporary = directory / "rpki.tmp"
    temporary.write_text(json.dumps(verified, indent=2) + "\n")
    temporary.replace(RUNS / "rpki-run.json")
    print(f"Run {run_id} | Trino {verified['query_id']} | {verified['tests']} dbt tests passed")
    print("Verified 14 RPKI daily balances and published Trino mart")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, choices=(500, 1000, 2000))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--mart")
    mode.add_argument("--load", action="store_true")
    mode.add_argument("--scale", type=int, choices=(1, 2), help="Executors for 800 msg/s bursts")
    args = parser.parse_args()
    dedicated_cluster()
    if args.scale:
        cluster(args.limit or 2000, load=True, scale=args.scale)
    elif args.load:
        cluster(args.limit or 500, load=True)
    elif args.mart:
        mart(args.mart)
    else:
        cluster(args.limit or 500)
