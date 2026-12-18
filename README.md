<h1 align="center">ConfigStream</h1>

<p align="center">
  Track configuration changes, distinguish retries from rollbacks, and replay history after a failure.
</p>

<p align="center">
  <a href="infra/k8s/overlays/local/kafka.yaml"><img src="https://img.shields.io/badge/Apache_Kafka-4.1-24292F" alt="Apache Kafka 4.1" /></a>
  <a href="src/spark/rpki_job.py"><img src="https://img.shields.io/badge/Apache_Spark-4.0-E25A1C" alt="Apache Spark 4.0" /></a>
  <a href="infra/airflow/dags/rpki.py"><img src="https://img.shields.io/badge/Apache_Airflow-2.10-017CEE" alt="Apache Airflow 2.10" /></a>
  <a href="infra/k8s/"><img src="https://img.shields.io/badge/Kubernetes-K3s-326CE5" alt="Kubernetes K3s" /></a>
  <br />
  <a href="infra/k8s/base/minio.yaml"><img src="https://img.shields.io/badge/MinIO-S3-C72E49" alt="MinIO S3" /></a>
  <a href="infra/lakehouse/rpki.py"><img src="https://img.shields.io/badge/Apache_Iceberg-Parquet-147D92" alt="Apache Iceberg Parquet" /></a>
  <a href="infra/trino/cluster.py"><img src="https://img.shields.io/badge/Trino-483-C72983" alt="Trino 483" /></a>
  <a href="infra/lakehouse/dbt/models/rpki_daily.sql"><img src="https://img.shields.io/badge/dbt-1.12-E75336" alt="dbt 1.12" /></a>
  <a href="src/search/sink.py"><img src="https://img.shields.io/badge/Elasticsearch-9.5-087D84" alt="Elasticsearch 9.5" /></a>
</p>

<p align="center">
  <strong><a href="https://github.com/kongwoang/ConfigStream/raw/refs/heads/final/docs/ConfigStream.pdf?download=1">Download the final report (PDF)</a></strong> ·
  <a href="#architecture">Architecture</a> ·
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

- Open [RPKI pipeline](http://127.0.0.1:13000/operations/?flow=rpki&run=report) or [Router recovery](http://127.0.0.1:13000/operations/?flow=router&run=report) to follow the runs in the report. Select **Replay flow** or pick a step to inspect its input, output and code.
- Open [RPKI States](http://127.0.0.1:13000/rpki/) and select a day to see how many routing permissions appeared or disappeared.

## Architecture

Airflow runs two workflows on demand. Both start with Kafka and Spark on K3s. After validation, the dashboard reads router history through FastAPI and daily RPKI balances from a JSON export.

![ConfigStream stores Spark output on MinIO and checks Iceberg tables with Trino and dbt. Router metadata goes to Elasticsearch and RPKI totals go to a JSON file.](docs/images/pipeline.png)

[Router recovery](docs/images/router-recovery.png) · [RPKI replay and publication](docs/images/rpki-sequence.png) · [Table lineage](docs/images/table-lineage.png) · [Editable diagrams](docs/figures/configstream.drawio)

### Follow a replay in code

| Step | Start here | What to look for |
| --- | --- | --- |
| 1. Schedule | [Airflow DAG](infra/airflow/dags/rpki.py) | Two tasks share one run ID through XCom. |
| 2. Submit | [Replay](infra/k8s/scripts/rpki_demo.py) → [Spark on K3s](infra/k8s/scripts/submit.py) | `replay()` seeds Kafka and `spark_command()` builds the cluster submission. |
| 3. Transform | [Spark job](src/spark/rpki_job.py) | Follow `run()` through `write_bronze()`, `canonical()` and `membership()`. |
| 4. Publish | [Iceberg and Trino](infra/lakehouse/rpki.py) → [dbt SQL](infra/lakehouse/dbt/models/rpki_daily.sql) | Verify daily totals before updating the [dashboard](frontend/components/dashboard/rpki-mart.tsx). |

See [datasets](data/README.md#other-datasets) for TerraDS, RIPE RIS and OpenINTEL.

<details>
<summary>Preview the dashboard</summary>

![Daily additions and removals in the RPKI dashboard](docs/images/rpki.png)

</details>

## Run on K3s

Use a [prepared K3s cluster](infra/k8s/README.md) with the project images, persistent volumes and credentials. Stop the local dashboard first to free port 13000.

```sh
make setup-full
make lakehouse-setup
make rpki-data
(cd frontend && npm ci)
```

On the prepared Mac, run these commands from the project root.

| Command | Action |
| --- | --- |
| `make up` | Start K3s, Airflow, the dashboard and monitoring in the background. Open the dashboard when ready. |
| `make status` | Check services and see local links and the active DAG. |
| `make down` | Stop managed services and the demo VM when idle. Keep the volumes and checkpoints. |

1. Run `make up`. On first use, enable `rpki_history` and `configstream` in [Airflow](http://127.0.0.1:18080/).
2. In [RPKI pipeline](http://127.0.0.1:13000/operations/?flow=rpki), choose 1,000 offsets per batch. Check **Replace executor** to test recovery. Select **Run pipeline** once.
3. Follow the Kafka backlog and Spark counts. Select **Airflow** for the task graph or **Run details** for the XCom ID. **Open RPKI States** shows the verified daily balances.
4. In [Router recovery](http://127.0.0.1:13000/operations/?flow=router), choose a delivery count and select **Run pipeline**. After the driver restarts, use **Open live history** to inspect the two versions and one change.

The local dashboard submits one DAG at a time. Spark temporarily pauses search on the demo node. **Replay flow** only walks through saved results. Follow the backlog in [Grafana](http://127.0.0.1:13001/d/configstream). Use `make rpki-layers` during Trino and `make rpki-show` after success to cross-check MinIO.

<details>
<summary>Development and test commands</summary>

| Command | What it does |
| --- | --- |
| `make help` | List available commands |
| `make kafka-up` | Start Kafka with [Docker Compose](infra/docker/compose.yaml). See the [local environment example](infra/docker/.env.example) for Python settings. |
| `make check` | Run lint, formatting checks and unit tests |
| `make api-test` | Test the API after `make setup-full` |
| `make spark-test` | Test Spark transformations with Java 21 after `make setup-full` |
| `make rpki-scale RPKI_EXECUTORS=2` | Measure Bronze lag on the prepared cluster with two executors |
| `make rpki-restore` | Check a backup in a temporary HDFS cluster after a successful RPKI run |

</details>

---

[CI](https://github.com/kongwoang/ConfigStream/actions/workflows/ci.yml) · [Report](docs/ConfigStream.pdf) · [Experiments](workloads/results/milestone/) · [Development branch](https://github.com/kongwoang/ConfigStream/tree/dev)

**IT4043E · Group 4** &nbsp; Pham Cong Hoang · Le Tien Hop · Mai Vu Hoang · Nguyen Duc Dung
