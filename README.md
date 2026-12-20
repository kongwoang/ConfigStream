<div align="center">
  <h1>ConfigStream</h1>
  <p><strong>Configuration history, streaming analytics, and recovery on a one-node K3s cluster</strong></p>
  <p>IT4043E · Big Data Storage and Processing · Group 4</p>

  <p>
    <a href="https://kongwoang.github.io/ConfigStream/"><img src="https://img.shields.io/badge/Project%20website-Open-111827?style=for-the-badge&logo=googlechrome&logoColor=white" alt="Open project website"></a>
    <a href="https://kongwoang.github.io/ConfigStream/report.pdf"><img src="https://img.shields.io/badge/Report-Download%20PDF-b91c1c?style=for-the-badge&logo=adobeacrobatreader&logoColor=white" alt="Download report PDF"></a>
    <a href="https://kongwoang.github.io/ConfigStream/slide.pdf"><img src="https://img.shields.io/badge/Slides-Download%20PDF-7c3aed?style=for-the-badge&logo=adobeacrobatreader&logoColor=white" alt="Download slides PDF"></a>
    <a href="docs/ConfigStream-Canva-History-Example.pdf"><img src="https://img.shields.io/badge/Worked%20example-Download%20PDF-0f766e?style=for-the-badge&logo=canva&logoColor=white" alt="Download the worked example slide"></a>
    <a href="docs/DEMO_GUIDE.md"><img src="https://img.shields.io/badge/Demo%20guide-Read-0f766e?style=for-the-badge&logo=readthedocs&logoColor=white" alt="Read demo guide"></a>
  </p>

  <p>
    <img src="https://img.shields.io/badge/Python-3.12-3776AB?style=flat-square&logo=python&logoColor=white" alt="Python 3.12">
    <img src="https://img.shields.io/badge/Spark-4.0.2-E25A1C?style=flat-square&logo=apachespark&logoColor=white" alt="Apache Spark 4.0.2">
    <img src="https://img.shields.io/badge/Kafka-4.1.2-231F20?style=flat-square&logo=apachekafka&logoColor=white" alt="Apache Kafka">
    <img src="https://img.shields.io/badge/Kubernetes-K3s-326CE5?style=flat-square&logo=kubernetes&logoColor=white" alt="Kubernetes K3s">
    <img src="https://img.shields.io/badge/MinIO-S3%20lake-C72E29?style=flat-square&logo=minio&logoColor=white" alt="MinIO">
    <img src="https://img.shields.io/badge/Iceberg-Lakehouse-0E7490?style=flat-square" alt="Apache Iceberg">
    <img src="https://img.shields.io/badge/Trino-SQL%20query-DD00A1?style=flat-square&logo=trino&logoColor=white" alt="Trino">
    <img src="https://img.shields.io/badge/dbt-Data%20tests-FF694B?style=flat-square&logo=dbt&logoColor=white" alt="dbt">
    <img src="https://img.shields.io/badge/Airflow-Orchestration-017CEE?style=flat-square&logo=apacheairflow&logoColor=white" alt="Apache Airflow">
    <img src="https://img.shields.io/badge/FastAPI-Serving-009688?style=flat-square&logo=fastapi&logoColor=white" alt="FastAPI">
    <img src="https://img.shields.io/badge/Next.js-Dashboard-000000?style=flat-square&logo=nextdotjs&logoColor=white" alt="Next.js">
  </p>
</div>

<p align="center">
  <img src="docs/images/pipeline.png" alt="ConfigStream data pipeline from sources through Kafka and Spark to the lakehouse, SQL validation, API and dashboard" width="100%">
</p>

## Overview

ConfigStream turns replayed configuration and network observations into queryable temporal history. The project demonstrates a complete data path from ingestion to presentation, with Spark transformations, Bronze–Silver–Gold publication, SQL validation, dashboard serving, and recovery after a controlled failure.

The final teaching setup runs on one local ARM64 K3s node. The one-node scope is intentional and documented. The recovery evidence covers process and pod restarts while data and checkpoints are retained. It does not claim node-loss durability or broker failover.

<div align="center">

[Architecture](#architecture) · [Tech stack](#tech-stack) · [Run the demo](#run-the-demo) · [Read the code](#read-the-code) · [Evidence](#evidence)

</div>

## What the project shows

| Capability | What to look for |
| --- | --- |
| **Streaming transformation** | Kafka deliveries are parsed, validated, deduplicated, normalized and transformed with Spark Structured Streaming. |
| **Bronze → Silver → Gold** | Bronze keeps deliveries, Silver removes retries and expands typed observations, and Gold publishes analytical representations. |
| **Lakehouse publication** | MinIO stores Parquet data and immutable manifests. Iceberg and dbt validate the tables before they reach the dashboard. |
| **Workflow orchestration** | Airflow submits Spark, waits for the storage layer, runs Trino and dbt checks, then verifies the published result. |
| **Failure recovery** | A driver or executor can be interrupted after a commit. The next run reuses the checkpoint and verifies that the committed history is still correct. |
| **One-node deployment** | K3s runs Kafka, MinIO, Spark driver and executor pods, Trino, Elasticsearch, FastAPI and the dashboard on the prepared Lima VM. |

## Architecture

![ConfigStream architecture](docs/images/pipeline.png)

### Data layers

| Layer | Stored data | Main code |
| --- | --- | --- |
| **Bronze** | Every Kafka delivery, including transport metadata and offsets | [`src/spark/rpki_job.py`](src/spark/rpki_job.py) and [`src/spark/streaming/sinks/lake.py`](src/spark/streaming/sinks/lake.py) |
| **Silver** | Typed, validated and deduplicated observations | [`src/spark/streaming/parser.py`](src/spark/streaming/parser.py), [`src/spark/streaming/validation.py`](src/spark/streaming/validation.py) |
| **Gold** | Daily permissions, configuration summaries and analytical marts | [`infra/lakehouse/dbt/models/`](infra/lakehouse/dbt/models/) and [`infra/lakehouse/rpki.py`](infra/lakehouse/rpki.py) |
| **Serving** | Search projection, API responses and dashboard views | [`src/search/`](src/search/), [`src/api/`](src/api/) and [`frontend/`](frontend/) |

### Dashboard preview

The dashboard exposes the same pipeline as the code and the Airflow graph. This view makes the layer counts visible from Bronze through Silver and Gold to the Trino/dbt mart.

![ConfigStream dashboard showing the RPKI Bronze, Silver, Gold and Trino/dbt layers](docs/images/rpki.png)

### Worked example

The sequence `10 → 20 → 10` can describe a real rollback or an old snapshot resent by the collector. The slide keeps those histories separate and shows why the pipeline retains snapshot identity, source version, event time, Kafka offset and content hash.

![Same values, different histories](docs/images/history-example.png)

Download the editable slide as [`ConfigStream-Canva-History-Example.pptx`](docs/ConfigStream-Canva-History-Example.pptx) or the one-page [`PDF`](docs/ConfigStream-Canva-History-Example.pdf).

## Tech stack

| Stack | Role in ConfigStream | Why it is here |
| --- | --- | --- |
| **Kafka** | Durable event transport and replayable offsets | Separates producers from Spark and makes duplicate and replay tests observable. |
| **Spark / PySpark** | Batch and streaming transformation engine | Performs schema validation, normalization, stateful version handling, joins, windows, UDFs and aggregations. |
| **MinIO + S3 API** | Object storage for the local data lake | Keeps the demo self-contained while using the same API shape as S3. |
| **Parquet** | Columnar file format | Provides typed, compact files for Spark, Trino and dbt. |
| **Iceberg** | Table and commit layer | Makes table metadata and immutable publication boundaries explicit. |
| **Trino** | SQL query and verification layer | Reads the published lake tables and exposes a second query engine for cross-checks. |
| **dbt** | SQL models and data tests | Builds the analytical mart and checks invariants such as adjacent versions and row balance. |
| **Airflow** | Workflow orchestration | Shows the dependency graph from Kafka and Spark through lakehouse validation and dashboard verification. |
| **Kubernetes / K3s** | Deployment and recovery environment | Runs all services as pods on one prepared ARM64 node and supports pod replacement. |
| **Lima** | Local virtual machine | Provides the isolated K3s host used by the teaching demo. |
| **Elasticsearch** | Derived metadata index | Supports configuration-history search without replacing the lake as the source of truth. |
| **FastAPI** | Read-only HTTP API | Serves health checks, snapshots, diffs, alerts and statistics to the dashboard. |
| **Next.js / React** | Presentation layer | Visualizes the pipeline, evidence, operations and recovery runs. |

## Run the demo

### Fast local demo

This path needs Python, Make and Node.js. It runs the processing walkthrough without Kafka or Kubernetes.

```sh
git clone --branch final --single-branch https://github.com/kongwoang/ConfigStream.git
cd ConfigStream
make setup
make processing-demo
```

To preview the static dashboard locally, run `make demo-ui` and open `http://127.0.0.1:13000/`.

### One-node presentation demo

Use the prepared teaching Mac with Lima and the pinned K3s tools available.

```sh
make setup-full
make lakehouse-setup
make rpki-data
make up
```

The managed lifecycle commands open the dashboard, report service health and stop only the processes started by the demo manager.

```sh
make status
make down
```

The repeatable presentation wrapper keeps the commands visible in the terminal.

```sh
python3 scripts/demo.py up
python3 scripts/demo.py rpki --limit 1000 --replace-executor
python3 scripts/demo.py router --copies 100
python3 scripts/demo.py competency
python3 scripts/demo.py status
python3 scripts/demo.py down
```

After an RPKI run, inspect the layer counts and the verified mart with `make rpki-layers` and `make rpki-show`.

Useful browser URLs after startup are listed by `make status`.

- Dashboard at `http://127.0.0.1:13000/operations/`
- Airflow at `http://127.0.0.1:18080`
- Grafana at `http://127.0.0.1:13001/d/configstream`

The complete Vietnamese rehearsal script is in [`docs/DEMO_GUIDE.md`](docs/DEMO_GUIDE.md).

## Read the code

Follow one RPKI job to explain the system during the defense.

1. [`infra/airflow/dags/rpki.py`](infra/airflow/dags/rpki.py) defines the workflow and the task dependency graph.
2. [`infra/k8s/scripts/submit.py`](infra/k8s/scripts/submit.py) submits Spark to the K3s cluster and records the driver and executor pods.
3. [`src/spark/rpki_job.py`](src/spark/rpki_job.py) reads Kafka, validates the source chunks and writes Bronze, Silver and Gold outputs.
4. [`src/spark/streaming/parser.py`](src/spark/streaming/parser.py) converts transport payloads into typed rows.
5. [`src/spark/streaming/validation.py`](src/spark/streaming/validation.py) rejects malformed records while preserving an auditable status.
6. [`src/spark/streaming/stateful.py`](src/spark/streaming/stateful.py) normalizes configuration versions, keeps bounded state and produces adjacent diffs.
7. [`src/spark/streaming/sinks/lake.py`](src/spark/streaming/sinks/lake.py) writes raw and processed outputs and keeps checkpoint progress separate from the lake commit.
8. [`infra/lakehouse/rpki.py`](infra/lakehouse/rpki.py) registers the published tables and compares the Spark counts with the SQL mart.
9. [`infra/lakehouse/dbt/models/rpki_daily.sql`](infra/lakehouse/dbt/models/rpki_daily.sql) builds the Trino/dbt analytical view.
10. [`src/api/`](src/api/) and [`frontend/`](frontend/) expose the verified result to the dashboard.

The smaller router path follows the same ideas through [`src/processing/normalization.py`](src/processing/normalization.py), [`src/processing/diff.py`](src/processing/diff.py), and [`infra/k8s/scripts/router_demo.py`](infra/k8s/scripts/router_demo.py).

## Fault tolerance and recovery

The recovery drill deliberately interrupts a Spark application after the lake manifest is committed and before checkpoint acknowledgement. The replacement run starts from the retained checkpoint, detects the already committed batch, and verifies the final counts instead of publishing a second logical history.

![Router recovery flow](docs/images/router-recovery.png)

Evidence files are kept in [`workloads/results/demo/`](workloads/results/demo/). The most useful receipts are [`recovery-300.json`](workloads/results/demo/recovery-300.json), [`recovery-3000.json`](workloads/results/demo/recovery-3000.json), [`rpki-k3s.json`](workloads/results/demo/rpki-k3s.json), and [`resources.json`](workloads/results/demo/resources.json).

## Evidence

| Experiment | Result | Receipt |
| --- | --- | --- |
| RPKI end-to-end | 5,062,923 source rows across 14 days with an exact transition audit | [`rpki-acceptance.json`](workloads/results/demo/rpki-acceptance.json) |
| Spark on K3s | Airflow, Spark, Trino and dbt completed on one ARM64 K3s node | [`rpki-k3s.json`](workloads/results/demo/rpki-k3s.json) |
| Controlled recovery | 300 and 3,000 duplicate-heavy deliveries recovered two versions and one diff after interruption | [`recovery-300.json`](workloads/results/demo/recovery-300.json) and [`recovery-3000.json`](workloads/results/demo/recovery-3000.json) |
| Spark competency | Pivot, unpivot, window, UDF, joins, persistence and streaming modes | [`spark-competency.json`](workloads/results/demo/spark-competency.json) |
| TerraDS analytics | GraphFrames and MLlib run through Airflow and Trino verification | [`terrads-analytics.json`](workloads/results/demo/terrads-analytics.json) |

Run the checks locally with the following commands.

```sh
make check
make api-test
make spark-test
```

## Repository map

| Path | Purpose |
| --- | --- |
| [`src/`](src/) | Python, Spark, lake, processing, API and search code |
| [`infra/`](infra/) | Airflow, K3s, lakehouse, Trino and monitoring setup |
| [`frontend/`](frontend/) | Next.js dashboard |
| [`tests/`](tests/) | Unit, Spark, API, integration and Kubernetes tests |
| [`workloads/results/`](workloads/results/) | Committed experiment receipts |
| [`docs/`](docs/) | Report, slides, diagrams and demo guide |
| [`site/`](site/) | Static project website source |

## Limitations and scope

The final teaching deployment is a one-node K3s setup with local persistent volumes. It demonstrates service orchestration, checkpoints, commit verification and recovery from process or pod interruption. It does not establish high availability after node loss, multi-node scheduling, or Kafka broker failover.

## Team

**Group 4**

Pham Cong Hoang · Le Tien Hop · Mai Vu Hoang · Nguyen Duc Dung

<div align="center">
  <sub>Built for IT4043E · Big Data Storage and Processing</sub>
</div>
