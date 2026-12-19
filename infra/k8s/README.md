# K3s setup

The final demo uses one Lima ARM64 VM named `configstream-k8s` with 3 CPUs, 6 GiB RAM and a 64 GiB disk.

| Namespace | Services |
| --- | --- |
| `cs-infra` | Kafka through Strimzi and MinIO |
| `cs-processing` | Spark, PVCs and temporary Trino |
| `cs-app` | Elasticsearch, FastAPI and the dashboard |

Use the pinned images in [`versions.json`](versions.json), the manifests under `base/` and `overlays/`, and the tools under [`platform/`](platform/).

## Commands

From the repository root:

```sh
make rpki-demo
make k8s-demo
make status
```

Useful entry points:

- [`rpki_demo.py`](scripts/rpki_demo.py) runs the RPKI workflow.
- [`router_demo.py`](scripts/router_demo.py) runs the router recovery test.
- [`submit.py`](scripts/submit.py) submits Spark applications.
- [`bootstrap.py`](platform/bootstrap.py) prepares the VM and cluster.

Keep PVCs and checkpoints after a failure. The tested recovery scope covers process and pod restarts on one node. Node loss and broker failover were not tested.
