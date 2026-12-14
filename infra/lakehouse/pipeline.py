"""Airflow tasks. Only the ten-character run ID passes through XCom."""

import argparse
import json
import os
import re
import subprocess
from contextlib import contextmanager
from pathlib import Path
from urllib.request import urlopen

from demo import publish, verify
from demo_cluster import get

from lake.config import LakeConfig
from search.bulk import write_actions
from search.client import create_client
from search.config import SearchConfig
from search.documents import bulk_action

PRIVATE = Path(".cache/phase20-k8s")
RUNS = Path(".cache/phase20-k8s-closure")


@contextmanager
def tunnel(namespace, service, port):
    command = [
        ".tools/k8s/kubectl",
        "-n",
        namespace,
        "port-forward",
        service if service.startswith("pod/") else f"svc/{service}",
        f":{port}",
        "--address",
        "127.0.0.1",
        "--pod-running-timeout=20s",
    ]
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as proc:
        try:
            match = re.search(r"127\.0\.0\.1:(\d+)", proc.stdout.readline())
            if not match:
                raise RuntimeError(f"Port-forward failed for {service}")
            yield "http://127.0.0.1:" + match[1]
        finally:
            proc.terminate()


def verified_rows(run):
    sql = run["quality"]
    key = "demo-" + run["run_id"]
    asset = key + "-router"
    versions = [(row["snapshot_id"], row["version"]) for row in sql["snapshots"]]
    pairs = [(d["old_snapshot_id"], d["new_snapshot_id"], d["changed"]) for d in sql["diffs"]]
    if (
        sql["asset_id"] != asset
        or sql["tests_passed"] < 9
        or sql["summary"] != [asset, 2, 2, 1, 1]
        or any(row["asset_id"] != asset for row in sql["snapshots"] + sql["diffs"])
        or versions != [(key + "-v1", 1), (key + "-v2", 2)]
        or pairs != [(key + "-v1", key + "-v2", 1)]
    ):
        raise ValueError("Invalid publication evidence")
    return sql


def index(run, password):
    sql = verified_rows(run)
    with tunnel("cs-app", "elasticsearch", 9200) as url:
        config = SearchConfig(url=url, index_prefix="cs20k1", username="elastic", password=password)
        with create_client(config) as client:
            for kind in ("snapshots", "diffs"):
                actions = [bulk_action(kind, row, config) for row in sql[kind]]
                write_actions(actions, config, client)
                client.indices.refresh(index=config.alias(kind))


def dashboard(run):
    sql = verified_rows(run)
    for kind, field in (("snapshots", "snapshot_id"), ("diffs", "diff_id")):
        url = f"http://127.0.0.1:13000/api/v1/{kind}?asset_id={sql['asset_id']}"
        with urlopen(url, timeout=10) as response:
            page = json.load(response)
        expected = {row[field] for row in sql[kind]}
        if (
            page["count"] != len(expected)
            or {row[field] for row in page["items"]} != expected
            or any(row["asset_id"] != sql["asset_id"] for row in page["items"])
        ):
            raise ValueError(f"Unexpected dashboard {kind}")
    return sql["asset_id"]


def execute(stage, run_id):
    if not re.fullmatch("[a-f0-9]{10}", run_id):
        raise ValueError("Invalid run ID")
    directory = RUNS / f"demo-{run_id}"
    run = json.loads((directory / "run.json").read_text())
    verify(run["stages"], run["stages"][0]["acknowledged"] // 3)
    if run["run_id"] != run_id or run["stages"][-1]["asset_id"] != f"demo-{run_id}-router":
        raise ValueError("Recovery evidence belongs to a different run")
    os.environ["KUBECONFIG"] = str(PRIVATE / "kubeconfig")
    if [n["metadata"]["name"] for n in get("nodes")["items"]] != ["configstream-k8s"]:
        raise RuntimeError("Use the dedicated K3s node")
    credentials = json.loads((PRIVATE / "demo-credentials.json").read_text())
    run.pop("published_asset", None)
    publish(directory, run, stage)
    try:
        if stage in ("iceberg", "dbt"):
            with tunnel("cs-infra", "minio", 9000) as endpoint:
                lake = LakeConfig(
                    credentials["MINIO_ROOT_USER"],
                    credentials["MINIO_ROOT_PASSWORD"],
                    endpoint,
                    "cs-owned-k8s",
                    "closure-demo-" + run_id,
                )
                if stage == "iceberg":
                    from infra.lakehouse.tables import build

                    if "iceberg" not in run:
                        run["iceberg"] = build(lake, run)
                    print("Iceberg", run["iceberg"]["history"])
                else:
                    from infra.lakehouse.quality import validate

                    run.pop("quality", None)
                    run["quality"] = validate(lake, run, directory)
        elif stage == "index":
            index(run, credentials["ELASTICSEARCH_PASSWORD"])
        else:
            run["published_asset"] = dashboard(run)
            print("Dashboard verified", run["published_asset"])
    except Exception:
        publish(directory, run, "failed")
        raise
    publish(
        directory,
        run,
        {"iceberg": "dbt", "dbt": "index", "index": "dashboard", "dashboard": "verified"}[stage],
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=("iceberg", "dbt", "index", "dashboard"))
    parser.add_argument("run_id")
    args = parser.parse_args()
    execute(args.stage, args.run_id)
