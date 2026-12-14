"""Prepare isolated demo inputs and manage single-node capacity."""

import base64
import hashlib
import io
import json
import subprocess
import sys
import zipfile
from contextlib import contextmanager
from pathlib import Path
from time import monotonic, sleep

import yaml
from bootstrap import ROOT, TOOLS
from safety import CAMPAIGNS, validate_live_campaign

SCRIPTS = Path(__file__).resolve().parent
PROCESSING = "cs-processing"
# The local GraphFrames analysis has its own runtime and does not run on K3s.
PACKAGES = (
    "schemas",
    "messaging",
    "processing",
    "lake",
    "spark",
    "search",
    "analytics",
    ":(exclude)analytics/terrads.py",
    ":(exclude)spark/competency",
)


def kubectl(*args, document=None, timeout=40):
    return subprocess.run(
        [str(TOOLS / "kubectl"), *args],
        input=json.dumps(document) if document else None,
        text=True,
        stdout=subprocess.PIPE,
        timeout=timeout,
        check=True,
    ).stdout


def get(*args):
    return json.loads(kubectl("get", *args, "-o", "json"))


def create(resource):
    print(kubectl("create", "-f", "-", document=resource).strip(), flush=True)


def source_bundle():
    # Use tracked Python paths only. Bytes come from the working tree so a rehearsal
    # can exercise an edit before committing. Never upload the host project directory.
    src = ROOT / "src"
    paths = (
        subprocess.check_output(["git", "ls-files", "-z", "--", *PACKAGES], cwd=src)
        .decode()
        .split("\0")
    )
    if "spark/streaming/main.py" not in paths:
        raise RuntimeError("Missing tracked Spark sources under src/")
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for path in sorted(p for p in paths if p.endswith(".py")):
            source = src / path
            if not source.resolve().is_relative_to(src) or source.is_symlink():
                raise ValueError("Only project source files may enter the demo bundle")
            archive.writestr(zipfile.ZipInfo(path), source.read_bytes(), zipfile.ZIP_DEFLATED)
    return {
        "source.zip": buffer.getvalue(),
        "application.py": (ROOT / "infra/k8s/application.py").read_bytes(),
        "rules.yaml": (ROOT / "rules/default.yaml").read_bytes(),
    }


def prepare(run_id, copies, *, rpki_limit=None, lose_executor=False, load=False):
    prefix = f"closure-demo-{run_id}"
    name = f"cs-demo-{run_id}"
    topic = f"config.snapshots.demo-{run_id}"
    files = source_bundle()
    create(
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "immutable": True,
            "metadata": {"name": name, "namespace": PROCESSING},
            "binaryData": {key: base64.b64encode(value).decode() for key, value in files.items()},
        }
    )
    config = yaml.safe_load((ROOT / "infra/k8s/overlays/closure/configuration.yaml").read_text())
    config["metadata"]["name"] = name + "-env"
    config["immutable"] = True
    config["data"].update(
        KAFKA_SNAPSHOTS_TOPIC=topic,
        CONFIGSTREAM_LAKE_PREFIX=prefix,
        CONFIGSTREAM_DEMO_EVIDENCE_DIR=f"/evidence/{prefix}",
        CONFIGSTREAM_DEMO_COPIES=str(copies),
        CONFIGSTREAM_RULES_FILE="/demo/rules.yaml",
        SPARK_CHECKPOINT_DIR=f"/evidence/{prefix}/checkpoint",
        SPARK_SHUFFLE_PARTITIONS="1",
    )
    if rpki_limit:
        config["data"].update(
            CONFIGSTREAM_WORKLOAD="rpki-load" if load else "rpki",
            RPKI_LOSE_EXECUTOR=str(lose_executor).lower(),
            SPARK_MAX_OFFSETS_PER_TRIGGER=str(rpki_limit),
            SPARK_SHUFFLE_PARTITIONS="12",
        )
    create(config)
    resources = yaml.safe_load_all((ROOT / "infra/k8s/overlays/local/kafka.yaml").read_text())
    resource = next(item for item in resources if item and item["kind"] == "KafkaTopic")
    resource["metadata"]["name"] = topic
    if load:
        resource["spec"]["config"]["retention.bytes"] = 1073741824
    create(resource)
    kubectl(
        "wait",
        "-n",
        "cs-infra",
        f"kafkatopic/{topic}",
        "--for=condition=Ready",
        "--timeout=120s",
        timeout=130,
    )
    return {key: hashlib.sha256(value).hexdigest() for key, value in files.items()}


@contextmanager
def monitor(run_id):
    directory = CAMPAIGNS / f"demo-{run_id}"
    with subprocess.Popen(
        [
            sys.executable,
            str(SCRIPTS / "safety.py"),
            "--campaign",
            directory.name,
            "--demo-run",
            run_id,
        ]
    ) as guard:
        try:
            deadline = monotonic() + 45
            while not (directory / "resources.json").exists():
                if guard.poll() is not None or monotonic() > deadline:
                    raise RuntimeError("Resource guard did not start")
                sleep(1)
            validate_live_campaign(directory)
            yield directory
        finally:
            guard.terminate()


@contextmanager
def serving_capacity(pause):
    if not pause:
        yield
        return
    target = "statefulset/elasticsearch"
    spec = get(target, "-n", "cs-app")["spec"]
    policy = spec.get("persistentVolumeClaimRetentionPolicy", {})
    if spec["replicas"] != 1 or policy.get("whenScaled", "Retain") != "Retain":
        raise RuntimeError("Expected a one-replica Elasticsearch with retained storage")
    print("Temporarily freeing Elasticsearch memory for native Spark", flush=True)
    try:
        kubectl("scale", target, "-n", "cs-app", "--current-replicas=1", "--replicas=0")
        kubectl(
            "wait",
            "-n",
            "cs-app",
            "--for=delete",
            "pod/elasticsearch-0",
            "--timeout=120s",
            timeout=130,
        )
        yield
    finally:
        kubectl("scale", target, "-n", "cs-app", "--replicas=1")
        for obj in (target, "deployment/api"):
            kubectl("rollout", "status", "-n", "cs-app", obj, "--timeout=240s", timeout=250)
        print("Serving restored", flush=True)
