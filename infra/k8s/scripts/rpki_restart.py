"""Restart one idle demo service and compare the same RPKI data before and after."""

import argparse
import json
import re
import sqlite3
from contextlib import closing
from hashlib import sha256
from time import monotonic, sleep

from infra.airflow.show_rpki import DB, selected_run
from infra.k8s.scripts.cluster import PROCESSING, RUNS, dedicated_cluster, get, kubectl, minio
from infra.k8s.scripts.rpki_demo import SOURCE
from lake.client import s3_client

NS = ("-n", "cs-infra")
TARGETS = {"kafka": ("configstream-single-0", "StrimziPodSet"), "minio": ("minio-0", "StatefulSet")}


def fingerprint(service, run):
    if service == "kafka":
        # Only public demo chunks from one partition. Never print or persist the payloads.
        command = (
            'set -eo pipefail; export KAFKA_HEAP_OPTS="-Xms32m -Xmx128m"; '
            "log=$(mktemp); trap 'rm -f \"$log\"' EXIT; "
            "/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 "
            f"--topic config.snapshots.demo-{run} --partition 0 --offset 0 "
            "--max-messages 5085 --timeout-ms 15000 --property print.key=true "
            '--property print.offset=true 2>"$log" | sha256sum; '
            'grep -qx "Processed a total of 5085 messages" "$log"'
        )
        pod, _ = TARGETS[service]
        return kubectl("exec", *NS, pod, "-c", "kafka", "--", "bash", "-c", command).split()[0]
    with minio(run) as lake:
        client = s3_client(lake)
        digest = sha256()
        archives = json.loads(SOURCE.read_text())["artifacts"]
        if len(archives) != 14:
            raise ValueError("Missing archive manifest")
        for day, item in enumerate(archives, 1):
            key = lake.object_key(f"source/{day}.xz")
            with client.get_object(Bucket=lake.bucket, Key=key)["Body"] as body:
                data = body.read()
                if sha256(data).hexdigest() != item["sha256"]:
                    raise ValueError(f"Invalid archive for day {day}")
                digest.update(data)
        return digest.hexdigest()


def ensure_idle(db):
    with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)) as conn:
        if conn.execute("SELECT 1 FROM dag_run WHERE state IN ('running','queued')").fetchone():
            raise RuntimeError("Wait for Airflow to become idle")
    pods = get("pods", "-n", PROCESSING)["items"]
    if any(p["status"]["phase"] not in {"Succeeded", "Failed"} for p in pods):
        raise RuntimeError("Wait for the processing namespace to become idle")


def identity(name, owner):
    pod = get("pod", name, *NS)
    meta = pod["metadata"]
    ready = any(c["type"] == "Ready" and c["status"] == "True" for c in pod["status"]["conditions"])
    if not ready or meta.get("deletionTimestamp"):
        raise RuntimeError(f"{name} is not ready")
    claim = "data-" + name
    volumes = [v.get("persistentVolumeClaim", {}).get("claimName") for v in pod["spec"]["volumes"]]
    controller = meta["ownerReferences"][0]
    if claim not in volumes or controller["kind"] != owner or controller["name"] != name[:-2]:
        raise RuntimeError("Unexpected service controller or volume")
    return meta["uid"], get("pvc", claim, *NS)["metadata"]["uid"]


def restart(service, run):
    if not re.fullmatch("[a-f0-9]{10}", run):
        raise ValueError("Invalid demo ID")
    ensure_idle(DB)
    name, owner = TARGETS[service]
    old, pvc = identity(name, owner)
    before = fingerprint(service, run)
    ensure_idle(DB)
    if identity(name, owner) != (old, pvc):
        raise RuntimeError("Pod or volume already changed")
    start = monotonic()
    print(f"Restarting {name}, keeping PVC data-{name}", flush=True)
    kubectl("delete", *NS, "pod", name, "--wait=false")
    while monotonic() - start < 240:
        pods = get("pods", *NS, "--field-selector", "metadata.name=" + name)["items"]
        if pods and pods[0]["metadata"]["uid"] != old:
            break
        sleep(1)
    else:
        raise TimeoutError(name)
    kubectl("wait", *NS, "pod/" + name, "--for=condition=Ready", "--timeout=240s", timeout=250)
    ready = round(monotonic() - start, 2)
    after = fingerprint(service, run)
    new, volume = identity(name, owner)
    if new == old or volume != pvc or before != after:
        raise ValueError("Storage identity or content changed")
    return dict(
        service=service,
        run=run,
        pod=name,
        previous=old,
        replacement=new,
        pvc=pvc,
        ready_s=ready,
        before=before,
        after=after,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("service", choices=TARGETS)
    args = parser.parse_args()
    dedicated_cluster()
    _, run = selected_run(DB)
    result = restart(args.service, run)
    report = json.dumps(result, indent=2)
    (RUNS / f"restart-{args.service}-{result['replacement']}.json").write_text(report)
    print(report)
