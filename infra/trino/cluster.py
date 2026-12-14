"""Run one loopback-only Trino coordinator/worker after Spark releases its pods."""

import json
from urllib.request import urlopen

from demo_cluster import PROCESSING, get, kubectl

from infra.lakehouse.pipeline import tunnel


def run(output, validate):
    ns = ("-n", PROCESSING)
    pod = kubectl("create", *ns, "-f", "infra/trino/pod.yaml", "-o", "name").strip()
    print(f"Trino on K3s: {pod}", flush=True)
    try:
        kubectl("wait", *ns, pod, "--for=condition=Ready", "--timeout=150s", timeout=160)
        status = get(pod, *ns)["status"]
        with tunnel(PROCESSING, pod, 8080) as endpoint:
            with urlopen(endpoint + "/v1/info", timeout=5) as response:
                info = json.load(response)
            if info["starting"] or info["nodeVersion"]["version"] != "483":
                raise RuntimeError("Expected a ready Trino 483 pod")
            return {
                "trino": "483",
                "pod": pod,
                "image_id": status["containerStatuses"][0]["imageID"],
                **validate(output, endpoint),
            }
    finally:
        try:
            (output / "trino.log").write_text(kubectl("logs", *ns, pod))
        finally:
            kubectl("delete", *ns, pod, "--ignore-not-found")
