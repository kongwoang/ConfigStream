<h1 align="center">ConfigStream</h1>

<p align="center">
  Track configuration changes, distinguish retries from rollbacks, and replay history after a failure.
</p>

<p align="center">
  <img src="docs/stack.svg" width="864" alt="Python 3.12, Kafka, Strimzi, Apache Spark 4.0, PySpark, Structured Streaming, RocksDB, MinIO, Parquet, Iceberg, PyIceberg, Trino, dbt, DuckDB, SQLite, HDFS, Java 21, Scala, Spark SQL, MLlib, GraphFrames, pandas, PyArrow, Elasticsearch, FastAPI, Uvicorn, Pydantic, Nginx, Node.js 24, Next.js 16, TypeScript, React, Tailwind CSS, Radix UI, TanStack Table, Recharts, Zod, Airflow, Kubernetes (K3s), Helm, Kustomize, Docker Compose, Lima, Prometheus, Grafana, GitHub Actions, Make, uv, Ruff, pytest, Vitest, Playwright, Prettier and Kubeconform" />
</p>

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="#dashboard">Dashboard</a> ·
  <a href="#run-on-k3s">Run on K3s</a> ·
  <a href="data/README.md">Datasets</a> ·
  <a href="docs/milestone-demo.md">Demo guide (VI)</a>
</p>

## Quick start

Install Git, Make and Python 3 with `venv` and `pip`. The first setup downloads uv and creates a Python 3.12 environment.

```sh
git clone --branch final --single-branch https://github.com/kongwoang/ConfigStream.git
cd ConfigStream
make setup
make processing-demo
```

The [local example](src/processing/demo.py) masks passwords and compares two router configurations. It runs without Kafka or Kubernetes.

```diff
- logging enabled
+ logging disabled
- telnet disabled
+ telnet enabled
```

## Dashboard

With Node.js 24, explore the saved runs locally.

```sh
(cd frontend && npm ci)
make demo-ui
```

- Open [Operations](http://127.0.0.1:13000/operations/) and select **Replay flow** to follow a router update through a driver restart.
- Open [RPKI States](http://127.0.0.1:13000/rpki/) and select a day to see how many routing permissions appeared or disappeared.

[![RPKI data flow from Kafka through the Bronze, Silver and Gold layers on MinIO to the verified Trino mart and Next.js dashboard](docs/pipeline.png)](https://github.com/kongwoang/ConfigStream/blob/dev/docs/figures/configstream-rpki.drawio)

[Spark](src/spark/rpki_job.py) keeps every Kafka delivery in Bronze, removes retried chunks in Silver and records each permission’s active days in Gold. [Airflow](infra/airflow/dags/rpki.py) passes the run ID to the SQL task. The dashboard updates only after [Trino and dbt](infra/lakehouse/dbt/models/rpki_daily.sql) verify the daily totals.

<details>
<summary>Preview the dashboard</summary>

![Daily additions and removals in the RPKI dashboard](docs/rpki.png)

</details>

## Run on K3s

Use a [prepared K3s cluster](infra/k8s/README.md) with the project images, persistent volumes and credentials. Stop the local dashboard first to free port 13000.

```sh
make setup-full
make lakehouse-setup
make rpki-data
(cd frontend && npm ci)
```

1. Start `make demo-live`, `make monitor` and `make airflow-ui` in separate terminals.
2. In [Airflow](http://127.0.0.1:18080/), enable `rpki_history` and select **Trigger DAG**. Set `limit=1000`. Enable `lose_executor` to test recovery during a Bronze write.
3. Watch the queue in [Grafana](http://127.0.0.1:13001/d/configstream). Run `make rpki-layers` while Trino is running, then `make rpki-show` after the DAG succeeds.

<details>
<summary>Development and test commands</summary>

| Command | What it does |
| --- | --- |
| `make help` | List available commands |
| `make check` | Run lint, formatting checks and unit tests |
| `make api-test` | Test the API after `make setup-full` |
| `make spark-test` | Test Spark transformations with Java 21 after `make setup-full` |
| `make rpki-scale RPKI_EXECUTORS=2` | Measure Bronze lag on the prepared cluster with two executors |
| `make rpki-restore` | Check a backup in a temporary HDFS cluster after a successful RPKI run |

</details>

---

[CI](https://github.com/kongwoang/ConfigStream/actions/workflows/ci.yml) · [Report](docs/ConfigStream.pdf) · [Experiments](workloads/results/milestone/) · [Development branch](https://github.com/kongwoang/ConfigStream/tree/dev)

**IT4043E · Group 4** &nbsp; Pham Cong Hoang · Le Tien Hop · Mai Vu Hoang · Nguyen Duc Dung
