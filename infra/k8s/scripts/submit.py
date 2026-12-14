"""Submit only owned-fixture native Kubernetes Spark jobs inside the registered budget."""

import argparse
import json
import re
import subprocess
from copy import deepcopy
from pathlib import Path
from time import time

import yaml

ROOT = Path(__file__).resolve().parents[3]
PRIVATE = ROOT / ".cache/phase20-k8s"
NAMESPACE = "cs-processing"


def pod_spec(
    image, *, spark=False, environment="configstream-env", search_writer=False, demo_code=None
):
    spec = {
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
                "image": image,
                "imagePullPolicy": "Never",
                "envFrom": [
                    {"configMapRef": {"name": environment}},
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
                "volumeMounts": [{"name": "evidence", "mountPath": "/evidence"}],
            }
        ],
        "volumes": [
            {"name": "evidence", "persistentVolumeClaim": {"claimName": "fixture-evidence"}}
        ],
    }
    if search_writer:
        spec["containers"][0]["envFrom"].append({"secretRef": {"name": "closure-search-writer"}})
    if demo_code:
        container = spec["containers"][0]
        # Python starts state workers with the current directory first on sys.path.
        # Keep the baked-in application tree from shadowing this run's source.zip.
        container["workingDir"] = "/runtime"
        spec["volumes"].append({"name": "demo", "configMap": {"name": demo_code}})
        container["volumeMounts"].append({"name": "demo", "mountPath": "/demo", "readOnly": True})
        container["env"] = [{"name": "PYTHONPATH", "value": "/demo/source.zip:/opt/configstream"}]
    return spec


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "mode", choices=("seed", "stream", "fail-stream", "batch", "roles", "integrity")
    )
    parser.add_argument("--image", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--campaign-directory")
    parser.add_argument("--environment", default="configstream-env")
    parser.add_argument("--search-writer", action="store_true")
    parser.add_argument("--demo-code", help="Immutable ConfigMap with the isolated demo source")
    parser.add_argument("--scale", type=int, choices=(1, 2), help="RPKI load test executors")
    args = parser.parse_args()
    if args.scale and (not args.demo_code or args.mode != "stream"):
        parser.error("--scale requires an isolated streaming demo")
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,39}", args.run_id):
        raise ValueError("Invalid run ID")
    if args.demo_code and (
        args.demo_code != f"cs-demo-{args.run_id}"
        or args.environment != f"{args.demo_code}-env"
        or not args.campaign_directory
        or args.search_writer
    ):
        raise ValueError("Expected an isolated demo environment")
    if ":latest" in args.image or not args.image.startswith("configstream-k8s:"):
        raise ValueError("Only versioned locally imported fixture application image allowed")
    return args


def job_deadline(args):
    if args.campaign_directory:
        from safety import validate_live_campaign

        validate_live_campaign(args.campaign_directory)
        return 900

    receipt = json.loads((PRIVATE / "execution-receipt.json").read_text())
    if time() - receipt["started_epoch"] >= receipt["cap_seconds"]:
        raise RuntimeError("Registered campaign cap exhausted")
    guard = json.loads((PRIVATE / "resource-watch.json").read_text())
    if guard["failure"] or not guard["samples"]:
        raise RuntimeError("Fail-closed resource sampling unavailable")
    measured_epoch = receipt["started_epoch"] + guard["samples"][-1]["seconds"]
    if not 0 <= time() - measured_epoch <= 15:
        raise RuntimeError("Resource sample stale; live guard required")
    return min(600, int(receipt["cap_seconds"] - (time() - receipt["started_epoch"])))


def spark_config(args):
    configuration = {
        "spark.kubernetes.namespace": NAMESPACE,
        "spark.kubernetes.container.image": args.image,
        "spark.kubernetes.container.image.pullPolicy": "Never",
        "spark.kubernetes.authenticate.driver.serviceAccountName": "spark",
        "spark.kubernetes.driver.podTemplateFile": "/template/template.yaml",
        "spark.kubernetes.executor.podTemplateFile": "/template/template.yaml",
        "spark.kubernetes.driver.podTemplateContainerName": "spark-kubernetes-executor",
        "spark.kubernetes.executor.podTemplateContainerName": "spark-kubernetes-executor",
        "spark.kubernetes.driver.label.configstream-owned": "phase20k",
        "spark.kubernetes.executor.label.configstream-owned": "phase20k",
        "spark.kubernetes.driver.request.cores": "250m",
        "spark.kubernetes.executor.request.cores": "500m",
        "spark.driver.memory": "768m",
        "spark.executor.memory": "768m",
        "spark.driver.memoryOverhead": "384m",
        "spark.executor.memoryOverhead": "384m",
        "spark.executor.instances": "1",
        "spark.kubernetes.executor.deleteOnTermination": "false",
        "spark.kubernetes.driver.ownPersistentVolumeClaim": "false",
        "spark.executor.cores": "1",
        "spark.pyspark.python": "/opt/configstream/.venv/bin/python",
        "spark.kubernetes.submission.waitAppCompletion": "true",
    }
    if args.demo_code:
        configuration.update(
            {
                "spark.kubernetes.driver.label.demo-run": args.run_id,
                "spark.kubernetes.executor.label.demo-run": args.run_id,
                "spark.kubernetes.driver.label.demo-stage": args.mode,
                "spark.kubernetes.executor.label.demo-stage": args.mode,
                "spark.driver.memory": "512m",
                "spark.executor.memory": "512m",
                "spark.driver.memoryOverhead": "384m",
                "spark.executor.memoryOverhead": "512m",
                "spark.executorEnv.PYTHONPATH": "/demo/source.zip:/opt/configstream",
                "spark.kubernetes.driverEnv.PYTHONPATH": "/demo/source.zip:/opt/configstream",
                "spark.sql.streaming.stateStore.rocksdb.boundedMemoryUsage": "true",
                "spark.sql.streaming.stateStore.rocksdb.maxMemoryUsageMB": "96",
                "spark.ui.enabled": "false",
            }
        )
    if getattr(args, "scale", None):
        # Fit two one-core workers alongside the driver on the same 6 GiB node.
        configuration.update(
            {
                "spark.executor.instances": str(args.scale),
                "spark.driver.memoryOverhead": "320m",
                "spark.executor.memoryOverhead": "256m",
                "spark.scheduler.minRegisteredResourcesRatio": "1.0",
                "spark.kubernetes.driverEnv.RPKI_SCALE": str(args.scale),
            }
        )
    return configuration


def spark_command(args, entry):
    """Submit the Python driver to the in-cluster API."""
    command = [
        "/opt/spark/bin/spark-submit",
        "--master",
        "k8s://https://kubernetes.default.svc:443",
        "--deploy-mode",
        "cluster",
        "--name",
        f"cs-{args.mode}-{args.run_id}",
    ]
    for name, value in spark_config(args).items():
        command.extend(["--conf", f"{name}={value}"])
    if args.demo_code:
        command.extend(["--py-files", "local:///demo/source.zip"])
    command.extend([f"local://{entry}", args.mode])
    return command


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
        "metadata": {"name": name, "namespace": NAMESPACE},
        "data": {"template.yaml": yaml.safe_dump(pod)},
    }


def job_resources(args, deadline):
    spec = pod_spec(
        args.image,
        spark=args.mode != "seed",
        environment=args.environment,
        search_writer=args.search_writer,
        demo_code=args.demo_code,
    )
    entry = "/demo/application.py" if args.demo_code else "/opt/configstream/application.py"
    container = spec["containers"][0]
    if args.mode == "seed":
        container["command"] = ["python", entry, "seed"]
    else:
        name = f"{args.demo_code}-template" if args.demo_code else "spark-template"
        yield mount_template(spec, name)
        container["command"] = spark_command(args, entry)
    labels = {"configstream-owned": "phase20k"}
    if args.demo_code:
        labels["demo-run"] = args.run_id
    yield {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": f"cs-{args.mode}-{args.run_id}",
            "namespace": NAMESPACE,
            "labels": labels,
        },
        "spec": {
            "backoffLimit": 0,
            "activeDeadlineSeconds": deadline,
            "template": {"metadata": {"labels": labels}, "spec": spec},
        },
    }


def main():
    args = parse_args()
    for resource in job_resources(args, job_deadline(args)):
        if resource["kind"] == "Job":
            (PRIVATE / f"{args.mode}-{args.run_id}.yaml").write_text(yaml.safe_dump(resource))
        apply(resource)


def apply(document):
    subprocess.run(
        [str(ROOT / ".tools/k8s/kubectl"), "apply", "-f", "-"],
        input=json.dumps(document),
        text=True,
        check=True,
    )


if __name__ == "__main__":
    main()
