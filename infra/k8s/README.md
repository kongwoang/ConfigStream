# ConfigStream Kubernetes

The [demo walkthrough](../../docs/milestone-demo.md) covers the prepared
single-node deployment. Start with `make demo-live`, then run `make k8s-demo`
in a second terminal. See the [recovery runs](../../workloads/results/milestone/)
and [original deployment results](../../docs/phase20-k8s-acceptance.md).

- [demo.py](scripts/demo.py) runs the producer, interruption, restart and batch checks.
- [demo_cluster.py](scripts/demo_cluster.py) prepares isolated inputs and restores search.
- [submit.py](scripts/submit.py) launches each [application](application.py) on K3s.

- `platform/lima.yaml`: 3 CPUs, 6 GiB RAM, 64 GiB disk for Spark and the temporary Trino image, no source mounts.
- `platform/lima-closure.yaml`: earlier 3 CPU, 7 GiB RAM, 48 GiB disk demonstration profile.
- `base/`: namespaces/RBAC, MinIO and owned evidence PVC.
- `overlays/local/`: RF1 Strimzi KRaft and topic.
- `overlays/closure/`: isolated owned pipeline configuration.
- `overlays/demo/`: persistent ES and read-only FastAPI.
- `overlays/multinode/`: gated requirements, not deployed HA.
- `scripts/`: bootstrap/build, exclusive safety guard, native submit, fixture
  environments, serving secrets, pod metrics and persistence inventory.
- `Dockerfile`/`versions.json`: locked application and pinned ARM64 software.

No private source/archive/checkpoint/credential is included in images or Git.
Old growth failure stays recorded; the owner authorized new20K.1 campaigns.
See [deployment](../../docs/kubernetes-deployment.md),
[operations](../../docs/kubernetes-operations.md) and
[recovery](../../docs/kubernetes-recovery.md). Never reset old receipts/PVCs.
