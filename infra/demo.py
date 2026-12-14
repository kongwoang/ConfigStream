"""Local shortcuts for the prepared ConfigStream Mac. Run from the repository root."""

import fcntl
import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
from time import monotonic, sleep
from urllib.request import urlopen

from infra.k8s.platform.bootstrap import LIMA_HOME, PRIVATE, ROOT, TOOLS, VM

CACHE = ROOT / ".cache/demo"
DASHBOARD = "http://127.0.0.1:13000/operations/?flow=rpki"
SERVICES = {"airflow-ui": (18080,), "monitor": (13001, 19090), "demo-live": (13000, 18800)}


def listening(port):
    with socket.socket() as client:
        client.settimeout(0.5)
        return client.connect_ex(("127.0.0.1", port)) == 0


def probe(address, *keys):
    try:
        with urlopen("http://127.0.0.1:" + address, timeout=2) as response:
            if not keys:
                return True
            data = json.load(response)
            for key in keys:
                data = data[key]
            return data
    except (OSError, ValueError, KeyError, TypeError):
        return None


def health():
    return {
        "Dashboard": probe("13000/control/rpki", "dag") == "rpki_history",
        "FastAPI": probe("13000/readyz", "status") == "ok",
        "Airflow": probe("18080/health", "scheduler", "status") == "healthy",
        "Grafana": probe("13001/api/health", "database") == "ok",
        "Prometheus": bool(probe("19090/-/ready")),
    }


def pending():
    checks = health()
    # Spark can temporarily borrow the RAM used by Elasticsearch.
    if checks["Dashboard"] and not checks["FastAPI"] and active_run():
        checks.pop("FastAPI")
    return ", ".join(name for name, ok in checks.items() if not ok)


def identity(pid):
    # A reused PID must never authorize stopping a different process group.
    result = subprocess.run(
        ["ps", "-p", str(pid), "-o", "pgid=,lstart="], text=True, stdout=subprocess.PIPE
    )
    fields = result.stdout.split()
    if pid > 1 and fields and fields[0] == str(pid):
        return " ".join(fields)


def owned():
    for name in SERVICES:
        path = CACHE / f"{name}.pid"
        if not path.exists():
            continue
        pid, stamp = json.loads(path.read_text())
        if stamp and identity(pid) == stamp:
            yield path.stem, pid


def start():
    running = dict(owned())
    for target, ports in SERVICES.items():
        if target in running or all(map(listening, ports)):
            continue
        if any(map(listening, ports)):
            sys.exit(f"Only part of {target} is running. Check ports {ports} before retrying.")
        print(f"Starting {target} ...", flush=True)
        with (CACHE / f"{target}.log").open("w") as log:
            child = subprocess.Popen(
                ["make", target],
                start_new_session=True,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        stamp = identity(child.pid)
        if not stamp:
            sys.exit(f"Could not start {target}. Check .cache/demo/{target}.log")
        (CACHE / f"{target}.pid").write_text(json.dumps([child.pid, stamp]))
        running[target] = child.pid

    deadline = monotonic() + 360
    previous = ""
    while waiting := pending():
        if waiting != previous:
            print(f"Waiting for {waiting} ...", flush=True)
            previous = waiting
        stopped = running.keys() - dict(owned()).keys()
        if stopped or monotonic() >= deadline:
            status()
            sys.exit("Check .cache/demo/ logs. Stop any read-only make demo-ui first.")
        sleep(2)
    status()
    subprocess.run(["open", DASHBOARD], check=True)


def active_run():
    db = ROOT / ".cache/airflow/airflow.db"
    if db.exists():
        with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as connection:
            active = connection.execute(
                "SELECT dag_id FROM dag_run WHERE state IN ('queued', 'running') LIMIT 1"
            ).fetchone()
        if active:
            return active[0]
    if probe("13000/control/rpki", "blocked") == "Submitting to Airflow":
        return "Submission"


def stop():
    groups = dict(owned())
    if not groups:
        print("No managed services are running.")
        return
    if active := active_run():
        sys.exit(f"{active} is active. Wait for Airflow before stopping.")
    cluster = "demo-live" in groups
    if cluster and vm_status() == "Running":
        pods = subprocess.check_output(
            [
                TOOLS / "kubectl",
                "--kubeconfig",
                PRIVATE / "kubeconfig",
                "--request-timeout=5s",
                "get",
                "pods",
                "-n",
                "cs-processing",
                "--field-selector=status.phase!=Succeeded,status.phase!=Failed",
                "-o",
                "name",
            ],
            text=True,
        )
        if pods.strip():
            sys.exit("K3s processing pods are active. Wait for them to finish.")
    for target, pid in reversed(list(owned())):
        print(f"Stopping {target} ...", flush=True)
        os.killpg(pid, signal.SIGINT if target == "airflow-ui" else signal.SIGTERM)
    deadline = monotonic() + 30
    while any(owned()) or any(listening(p) for name in groups for p in SERVICES[name]):
        if monotonic() >= deadline:
            sys.exit("Some services are still stopping. K3s was left running.")
        sleep(1)
    if cluster and vm_status() == "Running":
        subprocess.run(["limactl", "stop", VM], check=True)
    print("Stopped. Data and checkpoints retained.")


def vm_status():
    return subprocess.check_output(
        ["limactl", "list", VM, "--format", "{{.Status}}"], text=True
    ).strip()


def status():
    print(f"K3s VM       {vm_status()}")
    for name, ok in health().items():
        print(f"{name:12} {'Ready' if ok else 'Unavailable'}")
    if active := active_run():
        print(f"Airflow DAG  {active} active")
    print(DASHBOARD, "http://127.0.0.1:18080", "http://127.0.0.1:13001/d/configstream", sep="\n")


if __name__ == "__main__":
    os.umask(0o077)
    os.environ["LIMA_HOME"] = str(LIMA_HOME)
    os.environ["PATH"] = str(ROOT / ".tools/lima/bin") + os.pathsep + os.environ["PATH"]
    os.environ["LC_TIME"] = "C"
    CACHE.mkdir(parents=True, exist_ok=True)
    with (CACHE / "lock").open("a") as lock:
        if sys.argv[1] != "status":
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                sys.exit("Another start or stop is in progress.")
        {"up": start, "down": stop, "status": status}[sys.argv[1]]()
