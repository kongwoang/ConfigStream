"""Submit a seed Job or a Spark driver and verify the result on the dedicated K3s node."""

import json
import re
from copy import deepcopy
from time import monotonic, sleep

import yaml

from infra.k8s.platform.bootstrap import ROOT, VM
from infra.k8s.scripts.cluster import PROCESSING, create, get, kubectl
from infra.k8s.scripts.safety import validate_live_campaign

REVISION = json.loads((ROOT / "infra/k8s/versions.json").read_text())[
    "accepted_application_source_sha"
]
IMAGE = f"configstream-k8s:{REVISION}"
PYTHONPATH = "/demo/source.zip:/opt/configstream"


def submit(run_id, directory, mode, stage, *, observe=None, scale=None):
    """Wait for the Job, then check the native Spark driver as well as the launcher."""
    if directory.name != f"demo-{run_id}":
        raise ValueError("Run directory does not match the demo")
    validate_live_campaign(directory)
    print(f"Submitting {mode} on {VM}", flush=True)
    started = monotonic()
    for resource in job_resources(run_id, mode, scale=scale):
        create(resource)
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


def spark_command(run_id, mode, scale):
    """The launcher creates the driver in K3s. Both pods see the same source.zip."""
    command = [
        "/opt/spark/bin/spark-submit",
        "--master",
        "k8s://https://kubernetes.default.svc:443",
        "--deploy-mode",
        "cluster",
        "--name",
        f"cs-{mode}-{run_id}",
    ]
    for name, value in spark_config(run_id, mode, scale).items():
        command.extend(["--conf", f"{name}={value}"])
    return [
        *command,
        "--py-files",
        "local:///demo/source.zip",
        "local:///demo/application.py",
        mode,
    ]


def pod_spec(name, *, spark):
    return {
        "serviceAccountName": "spark" if spark else "default",
        "automountServiceAccountToken": spark,
        "restartPolicy": "Never",
        "securityContext": {
            "runAsUser": 185,
            "runAsGroup": 185,
            "runAsNonRoot": True,
            "fsGroup": 185,
            "seccompProfile": {"type": "RuntimeDefault"},
        },
        "containers": [
            {
                "name": "spark-kubernetes-driver" if spark else "fixture",
                "image": IMAGE,
                "imagePullPolicy": "Never",
                "envFrom": [
                    {"configMapRef": {"name": name + "-env"}},
                    {"secretRef": {"name": "minio-credentials"}},
                ],
                "securityContext": {
                    "allowPrivilegeEscalation": False,
                    "capabilities": {"drop": ["ALL"]},
                },
                "resources": {
                    "requests": {"cpu": "100m", "memory": "256Mi"},
                    "limits": {"cpu": "1", "memory": "1536Mi"},
                },
                # Keep the baked-in code out of the state worker's working directory.
                "workingDir": "/runtime",
                "env": [{"name": "PYTHONPATH", "value": PYTHONPATH}],
                "volumeMounts": [
                    {"name": "evidence", "mountPath": "/evidence"},
                    {"name": "demo", "mountPath": "/demo", "readOnly": True},
                ],
            }
        ],
        "volumes": [
            {"name": "evidence", "persistentVolumeClaim": {"claimName": "fixture-evidence"}},
            {"name": "demo", "configMap": {"name": name}},
        ],
    }


def spark_config(run_id, mode, scale=None):
    configuration = {
        "spark.kubernetes.namespace": PROCESSING,
        "spark.kubernetes.container.image": IMAGE,
        "spark.kubernetes.container.image.pullPolicy": "Never",
        "spark.kubernetes.authenticate.driver.serviceAccountName": "spark",
        "spark.kubernetes.driver.request.cores": "250m",
        "spark.kubernetes.executor.request.cores": "500m",
        "spark.executor.instances": "1",
        "spark.kubernetes.executor.deleteOnTermination": "false",
        "spark.kubernetes.driver.ownPersistentVolumeClaim": "false",
        "spark.executor.cores": "1",
        "spark.pyspark.python": "/opt/configstream/.venv/bin/python",
        "spark.kubernetes.submission.waitAppCompletion": "true",
        "spark.driver.memory": "512m",
        "spark.executor.memory": "512m",
        "spark.driver.memoryOverhead": "384m",
        "spark.executor.memoryOverhead": "512m",
        "spark.executorEnv.PYTHONPATH": PYTHONPATH,
        "spark.kubernetes.driverEnv.PYTHONPATH": PYTHONPATH,
        "spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage": "true",
        "spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB": "96",
        "spark.ui.enabled": "false",
    }
    for role in ("driver", "executor"):
        prefix = f"spark.kubernetes.{role}"
        configuration[f"{prefix}.podTemplateFile"] = "/template/template.yaml"
        configuration[f"{prefix}.podTemplateContainerName"] = "spark-kubernetes-executor"
        configuration[f"{prefix}.label.configstream-owned"] = "phase20k"
        configuration[f"{prefix}.label.demo-run"] = run_id
        configuration[f"{prefix}.label.demo-stage"] = mode
    if scale is not None:
        if mode != "stream" or scale not in (1, 2):
            raise ValueError("Scaling requires a stream with one or two executors")
        # Fit two one-core workers alongside the driver on the same 6 GiB node.
        configuration.update(
            {
                "spark.executor.instances": str(scale),
                "spark.driver.memoryOverhead": "320m",
                "spark.executor.memoryOverhead": "256m",
                "spark.scheduler.minRegisteredResourcesRatio": "1.0",
                "spark.kubernetes.driverEnv.RPKI_SCALE": str(scale),
            }
        )
    return configuration


def mount_template(spec, name):
    """The launcher, driver and executor share mounts, credentials and security settings."""
    spec["volumes"].append({"name": "template", "configMap": {"name": name}})
    spec["containers"][0]["volumeMounts"].append({"name": "template", "mountPath": "/template"})
    template = deepcopy(spec)
    template["containers"][0]["name"] = "spark-kubernetes-executor"
    pod = {"apiVersion": "v1", "kind": "Pod", "spec": template}
    return {
        "apiVersion": "v1",
        "kind": "ConfigMap",
        "metadata": {"name": name, "namespace": PROCESSING},
        "data": {"template.yaml": yaml.safe_dump(pod)},
    }


def job_resources(run_id, mode, *, scale=None):
    if not re.fullmatch("[0-9a-f]{10}", run_id) or not re.fullmatch("[0-9a-f]{40}", REVISION):
        raise ValueError("Expected an isolated run and pinned image")
    if mode not in {"seed", "stream", "fail-stream", "batch"}:
        raise ValueError(f"Unknown stage: {mode}")
    name = f"cs-demo-{run_id}"
    spec = pod_spec(name, spark=mode != "seed")
    container = spec["containers"][0]
    if mode == "seed":
        if scale is not None:
            raise ValueError("Seed does not use executors")
        container["command"] = ["python", "/demo/application.py", "seed"]
    else:
        command = spark_command(run_id, mode, scale)
        yield mount_template(spec, f"{name}-{mode}-template")
        container["command"] = command
    labels = {"configstream-owned": "phase20k", "demo-run": run_id}
    yield {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": f"cs-{mode}-{run_id}",
            "namespace": PROCESSING,
            "labels": labels,
        },
        "spec": {
            "backoffLimit": 0,
            "activeDeadlineSeconds": 900,
            "template": {"metadata": {"labels": labels}, "spec": spec},
        },
    }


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
