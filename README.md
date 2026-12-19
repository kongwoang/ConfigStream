# ConfigStream

ConfigStream preserves configuration history from replayed data. It uses Kafka, Spark, MinIO/Iceberg, Trino, FastAPI and a Next.js dashboard.

**Course** IT4043E — Big Data Storage and Processing
**Group** 4 — Pham Cong Hoang, Le Tien Hop, Mai Vu Hoang, Nguyen Duc Dung

[Final report](docs/ConfigStream.pdf) · [Evidence](workloads/results/README.md) · [K3s notes](infra/k8s/README.md) · [Project site](https://kongwoang.github.io/ConfigStream/)

## Architecture

```text
Sources → Kafka → Spark → MinIO/Iceberg → Trino/dbt → FastAPI → Dashboard
                  ↑
              Airflow
```

- Kafka keeps delivery offsets and replay order.
- Spark validates, normalizes and transforms the records.
- MinIO and Iceberg keep the committed history.
- Trino and dbt validate the published tables.
- FastAPI and Next.js serve the dashboard.
- K3s runs the local services. The tested setup uses one node.

See the [architecture figure](docs/images/pipeline.png) and the [editable diagrams](docs/figures/configstream.drawio).

## Repository map

| Path | Purpose |
| --- | --- |
| `src/` | Core Python, Spark, API, storage and search code |
| `infra/` | Airflow, K3s, Docker, lakehouse and monitoring setup |
| `frontend/` | Next.js dashboard |
| `tests/` | Unit and integration tests |
| `workloads/results/` | Committed experiment receipts |
| `docs/` | Report, slides and figures |
| `site/` | Static report and slide viewer |

## Quick start

```sh
git clone --branch final --single-branch https://github.com/kongwoang/ConfigStream.git
cd ConfigStream
make setup
make processing-demo
```

The local processing demo runs without Kafka or Kubernetes.

## Dashboard

```sh
(cd frontend && npm ci)
make demo-ui
```

Open `http://127.0.0.1:13000/`. The dashboard includes saved router recovery and RPKI runs.

## K3s run

Use a prepared K3s machine. See the [K3s notes](infra/k8s/README.md).

```sh
make setup-full
make lakehouse-setup
make rpki-data
make up
```

Useful commands:

```sh
make status
make rpki-show
make down
```

## Tests

```sh
make check
make api-test
make spark-test
```

## Data and evidence

- [Dataset notes](data/README.md)
- [Recorded evidence](workloads/results/README.md)
- [Figures](docs/figures/README.md)

The final branch contains the committed report and evidence used by the project site.
