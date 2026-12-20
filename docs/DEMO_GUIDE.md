# ConfigStream demo guide

This is the presentation runbook for the prepared one-node K3s machine. The
wrapper keeps the existing Make targets visible, starts the dashboard, and can
run either workflow.

## Before the rehearsal

Run the setup once from the repository root.

```sh
make setup-full
make lakehouse-setup
make rpki-data
```

Java 21 and Node.js 24 are required. The final demo uses one Lima ARM64 VM
named `configstream-k8s` with 3 CPUs, 6 GiB RAM and a 64 GiB disk. The cluster
notes are in `infra/k8s/README.md`.

## One command to start the demo

```sh
python3 scripts/demo.py up
```

The command starts K3s, the serving stack, the Airflow scheduler, Prometheus,
Grafana and the dashboard. It opens the RPKI operations page at
`http://127.0.0.1:13000/operations/?flow=rpki`.

Use the dashboard's **Run pipeline** button for an interactive rehearsal. Set
the RPKI batch size to `1000` and enable **Replace executor** when the failure
and recovery path is part of the demo.

The command-line equivalents are useful when a repeatable receipt is needed.

```sh
python3 scripts/demo.py rpki --limit 1000 --replace-executor
python3 scripts/demo.py router --copies 100
python3 scripts/demo.py competency
python3 scripts/demo.py status
python3 scripts/demo.py down
```

The RPKI command runs the Airflow DAG, checks Bronze/Silver/Gold, and checks the
published Trino result. It leaves the run evidence under `.cache/phase20-k8s-closure/`.
The router command runs the complete recovery DAG and publishes the router
metadata used by the dashboard.

The competency command is a short local Spark run for the rubric's transformation
questions. It records pivot/unpivot, a cumulative window, a scalar UDF, a grouped
pandas aggregate, broadcast and sort-merge joins, partition pruning,
`MEMORY_AND_DISK` persistence, bucketing, and `update`/`complete` streaming modes
in `.cache/spark-competency/receipt.json`.

## What to show in the RPKI flow

1. **RIPE NCC → Kafka**. `src/spark/rpki_job.py:19` reads the fourteen verified
   archives in chunks of at most 1,000 rows. The first chunk of each day is sent
   twice, so the demo has real duplicate deliveries.
2. **Kafka → Bronze**. `src/spark/rpki_job.py:57` uses
   `readStream.format("kafka")` and `foreachBatch`. Every Kafka offset, key,
   payload, partition and timestamp is retained in Parquet.
3. **Bronze → Silver**. `src/spark/rpki_job.py:94` groups by chunk identity,
   rejects conflicting hashes, broadcasts the small key table, keeps the earliest
   offset and explodes each payload into typed `(day_id, asn, prefix, max_length)`
   rows.
4. **Silver → Gold**. `src/spark/rpki_job.py:113` groups by authorization and
   uses `bit_or(shiftleft(1, day_id - 1))` to encode the days on which it appears.
5. **Gold → Trino/dbt**. `infra/lakehouse/rpki.py:58` registers the immutable
   Spark Parquet files in Iceberg, checks all three row counts, runs dbt and
   compares the daily mart with the independent SQLite oracle. The SQL window is
   in `infra/lakehouse/dbt/models/rpki_daily.sql`.
6. **Publication**. The verified JSON is written only after the SQL checks and is
   then read by the Next.js dashboard.

In Airflow, the two tasks are `kafka_spark_k3s >> iceberg_trino_dbt` in
`infra/airflow/dags/rpki.py:39-61`. The first task returns a run ID through XCom.
The second task uses that ID to locate the same MinIO prefix.

## What to show for fault tolerance

Enable **Replace executor** in the RPKI controls. The first Bronze batch is
deliberately interrupted by `src/spark/rpki_job.py:161`. Kubernetes replaces the
executor, Spark retries the failed work, and the output counts remain unchanged.
The result to say aloud is “the replacement recovered the batch and the Trino
mart still matched the independent oracle.”

For the router recovery story, use the router flow. The intended fault is the
driver stopping after the MinIO manifest is committed but before the Spark
checkpoint is acknowledged. `infra/k8s/application.py:166-175` records the
fault, the second run resumes from the checkpoint, and the batch verifier at
`infra/k8s/application.py:178-220` checks the exact snapshots, offsets and diff.

## Local processing fallback

If K3s cannot start during the rehearsal, the transformation itself can still be
shown without infrastructure.

```sh
make setup
make processing-demo
```

This exercises `src/processing/normalization.py` and `src/processing/diff.py`.
It shows volatile comments removed, settings canonicalized, secrets masked and
the changed configuration lines emitted. It is a code-level fallback, not the
full Spark/Kafka/K3s demo.

## Claims to qualify

- The tested deployment has one K3s node. It demonstrates pod, executor, driver,
  Kafka-volume and MinIO-volume recovery while the host remains available.
- The live pipeline stores data in MinIO with Parquet/Iceberg. `make rpki-restore`
  runs a separate MiniDFSCluster drill with two DataNodes and verifies archive
  restoration. It does not turn the production storage into HDFS or test host-loss
  recovery.
- The short load trials measure backlog drain under the configured one-node
  resource budget. They do not establish sustained cluster capacity.
