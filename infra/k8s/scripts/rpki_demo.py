"""Stage verified public inputs, run the native K3s job and publish only checked totals."""

import argparse
import json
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


def observe(directory, run_id, total):
    try:
        pods = get("pods", "-n", PROCESSING, "-l", f"demo-run={run_id},spark-role=driver")["items"]
        if len(pods) != 1 or pods[0]["status"]["phase"] not in ("Running", "Succeeded"):
            return
        log = kubectl(
            "logs", "-n", PROCESSING, pods[0]["metadata"]["name"], "--tail=150", timeout=4
        )
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
        return
    read = re.findall(r"^RPKI_READ (\d+)$", log, re.MULTILINE)
    backlog(directory, total - int(read[-1]) if read else total)


def cluster(limit):
    run_id = uuid4().hex[:10]
    versions = json.loads(Path("infra/k8s/versions.json").read_text())
    image = "configstream-k8s:" + versions["accepted_application_source_sha"]
    with monitor(run_id) as directory:
        with minio(run_id) as lake:
            stage(lake)
        with serving_capacity(True):
            source = prepare(run_id, 1, rpki_limit=limit)
            seed = submit(run_id, image, directory, "seed", "kafka")
            backlog(directory, seed["messages"])
            try:
                spark = submit(
                    run_id,
                    image,
                    directory,
                    "stream",
                    "rpki",
                    observe=lambda: observe(directory, run_id, seed["messages"]),
                )
            except BaseException:
                backlog(directory, None)
                raise
            backlog(directory, 0)
        validate_live_campaign(directory)
        if seed["rows"] != spark["silver"] or seed["messages"] != spark["offsets"]:
            raise ValueError("RPKI replay lost records")
        result = dict(limit=limit, source=source, seed=seed, spark=spark)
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
    parser.add_argument("--limit", type=int, choices=(500, 1000, 2000), default=500)
    parser.add_argument("--mart")
    args = parser.parse_args()
    dedicated_cluster()
    if args.mart:
        mart(args.mart)
    else:
        cluster(args.limit)
