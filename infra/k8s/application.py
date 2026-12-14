"""K3s entry point for the RPKI pipeline and the router recovery demo."""

import argparse
import json
import os
import socket
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path

from spark.common.config import SparkConfig
from spark.common.runtime import create_session


def run(mode):
    config = SparkConfig.from_env()
    if config.lake is None:
        raise ValueError("Kubernetes demonstration requires the committed lake")
    wait_for_lake(config.lake)
    workload = os.getenv("CONFIGSTREAM_WORKLOAD", "router")
    if workload == "router":
        if mode == "seed":
            return seed(config)
        with spark_session(config, mode) as session:
            if mode == "batch":
                return batch(session, config)
            return stream(session, config, fail=mode == "fail-stream")

    from spark import rpki_job, rpki_load

    if workload == "rpki" and mode == "seed":
        return emit("kafka", **rpki_job.seed(config))
    if workload not in {"rpki", "rpki-load"} or mode != "stream":
        raise ValueError(f"Unsupported job: {workload}/{mode}")
    with spark_session(config, mode) as session:
        if workload == "rpki-load":
            return emit("load", **rpki_load.run(session, config))
        emit("rpki", **rpki_job.run(session, config))


@contextmanager
def spark_session(config, mode):
    session = create_session(config, from_submit=True, kafka=mode != "batch")
    try:
        yield session
    finally:
        session.stop()
        # A blocked JVM accept() can outlive the Python driver on this Lima kernel.
        # Wake that listener after shutdown without overriding the job's exit status.
        gateway = session.sparkContext._gateway
        port = gateway.gateway_parameters.port
        gateway.shutdown()
        with suppress(OSError):
            socket.create_connection(("127.0.0.1", port), timeout=1).close()


def evidence_dir():
    directory = Path(os.environ.get("CONFIGSTREAM_DEMO_EVIDENCE_DIR", "/evidence"))
    directory.mkdir(parents=True, exist_ok=True)
    return directory


def emit(stage, **values):
    print("CONFIGSTREAM " + json.dumps({"stage": stage, **values}, sort_keys=True), flush=True)


def committed_batch(config, batch_id):
    from lake.client import load_commit
    from spark.streaming.sinks.lake import checkpoint_query_id, validate_manifest

    query_id = checkpoint_query_id(config)
    commit = load_commit(config.lake, query_id, batch_id)
    if not commit or commit.get("format_version") != "2.0":
        raise RuntimeError("Missing v2 lake commit for recovery demonstration")
    validate_manifest(commit)
    return {
        "query_id": query_id,
        "batch_id": batch_id,
        "counts": commit["counts"],
        "manifest_sha256": sha256(json.dumps(commit, sort_keys=True).encode()).hexdigest(),
        "checkpoint_ack": (config.checkpoint_dir / "commits" / str(batch_id)).is_file(),
    }


def wait_for_lake(lake):
    """Retry only the startup check, before any Kafka deliveries or Spark writes."""
    from time import sleep

    from botocore.exceptions import EndpointConnectionError

    from lake.client import ensure_bucket

    for delay in (2, 4, 8):
        try:
            return ensure_bucket(lake)
        except EndpointConnectionError:
            print(f"MinIO unavailable at startup, retrying in {delay}s", flush=True)
            sleep(delay)
    ensure_bucket(lake)


def fixture_id(config):
    _, separator, suffix = config.snapshots_topic.partition(".demo-")
    if not separator or not suffix:
        raise ValueError("Router recovery requires an isolated demo topic")
    return f"demo-{suffix}"


def seed(config):
    from messaging.config import KafkaConfig
    from messaging.kafka_producer import KafkaProducer
    from schemas import ConfigSnapshot

    key = fixture_id(config)
    timestamp = datetime(2026, 1, 1, tzinfo=UTC)
    snapshots = [
        ConfigSnapshot(
            snapshot_id=f"{key}-v{version}",
            asset_id=f"{key}-router",
            version=version,
            event_time=timestamp,
            ingest_time=timestamp,
            hash=sha256(content.encode()).hexdigest(),
            content=content,
        )
        for version, content in ((1, "timeout=10\n"), (2, "timeout=20\n"))
    ]
    copies = int(os.environ.get("CONFIGSTREAM_DEMO_COPIES", "1"))
    if not 1 <= copies <= 1000:
        raise ValueError("Expected 1..1000 copies")
    with KafkaProducer(KafkaConfig.from_env()) as producer:
        for _ in range(copies):
            for snapshot in (*snapshots, snapshots[0]):
                producer.publish(snapshot)
    result = dict(acknowledged=producer.delivered, distinct_versions=2)
    (evidence_dir() / "producer.json").write_text(json.dumps(result))
    emit("kafka", topic=config.snapshots_topic, **result)


def stream(session, config, *, fail):
    from processing.rules import load_rules
    from spark.streaming.kafka_source import read_snapshots
    from spark.streaming.main import monitor_query, start_stateful
    from spark.streaming.parser import parse_records
    from spark.streaming.validation import classify_records

    raw = read_snapshots(session, config)
    classified = classify_records(parse_records(raw))
    query = start_stateful(
        classified,
        config,
        load_rules(config.rules_file),
        available_now=True,
        raw_records=raw,
        after_commit=interrupt_once if fail else None,
    )
    monitor_query(query, available_now=True)
    emit("stream", query_id=str(query.id), master=session.sparkContext.master)
    (evidence_dir() / "query-id").write_text(str(query.id))
    (evidence_dir() / "stream-progress.json").write_text(
        json.dumps([json.loads(progress.json) for progress in query.recentProgress])
    )


def interrupt_once(config, batch_id):
    marker = evidence_dir() / "commit-before-ack.json"
    if marker.exists():
        return
    proof = committed_batch(config, batch_id)
    if proof["checkpoint_ack"]:
        raise RuntimeError("Cannot inject failure after checkpoint ACK")
    marker.write_text(json.dumps({**proof, "fault": "after_commit"}))
    emit("after_commit", **proof)
    raise RuntimeError("Owned commit-before-checkpoint interruption")


def batch(session, config):
    from spark.streaming.sinks.lake import read_committed

    query_id = (evidence_dir() / "query-id").read_text().strip()
    frame = read_committed(session, config.lake, "processed/snapshots", query_id=query_id)
    fields = [
        "asset_id",
        "version",
        "event_time",
        "ingest_time",
        "raw_hash",
        "normalized_hash",
        "normalization_version",
        "normalized_content",
    ]
    rows = frame.select("snapshot_id", *fields).take(3)
    actual = {row.snapshot_id: tuple(row)[1:] for row in rows}
    key = fixture_id(config)
    timestamp = datetime(2026, 1, 1)
    expected = {
        f"{key}-v{version}": (
            f"{key}-router",
            version,
            timestamp,
            timestamp,
            sha256(content.encode()).hexdigest(),
            sha256(content.encode()).hexdigest(),
            "text-v1",
            content,
        )
        for version, content in ((1, "timeout=10\n"), (2, "timeout=20\n"))
    }
    if len(rows) != 2 or actual != expected:
        raise RuntimeError("Independent owned fixture projection disagrees")
    diffs = read_committed(session, config.lake, "processed/diffs", query_id=query_id)
    pairs = diffs.select("old_snapshot_id", "new_snapshot_id", "asset_id", "changed").take(2)
    if pairs != [(f"{key}-v1", f"{key}-v2", f"{key}-router", 1)]:
        raise RuntimeError("Expected exactly one adjacent change from v1 to v2")
    result = {
        "mode": "native-kubernetes-batch",
        "master": session.sparkContext.master,
        "snapshots": len(rows),
        "exact_projection": "PASS",
        "adjacent_diffs": 1,
        "query_id": query_id,
    }
    raw = read_committed(session, config.lake, "raw/snapshots", query_id=query_id)
    check_delivery(raw, config, result)
    emit("verified", changed=pairs[0].changed, **result)
    (evidence_dir() / "batch-result.json").write_text(json.dumps(result))


def check_delivery(raw, config, result):
    from time import perf_counter

    from pyspark.sql import functions as F

    started = perf_counter()
    delivery = raw.agg(
        F.count("*").alias("rows"),
        F.countDistinct("kafka_partition", "kafka_offset").alias("offsets"),
        F.min("kafka_offset").alias("first"),
        F.max("kafka_offset").alias("last"),
        F.collect_set("kafka_topic").alias("topics"),
    ).first()
    expected_rows = int(os.environ["CONFIGSTREAM_DEMO_COPIES"]) * 3
    if tuple(delivery) != (
        expected_rows,
        expected_rows,
        0,
        expected_rows - 1,
        [config.snapshots_topic],
    ):
        raise RuntimeError("Unexpected demo delivery history")
    result.update(
        raw_rows=delivery.rows,
        offsets=delivery.offsets,
        asset_id=f"{fixture_id(config)}-router",
        spark_seconds=round(perf_counter() - started, 4),
    )
    proof = committed_batch(config, 0)
    if not proof["checkpoint_ack"] or proof["query_id"] != result["query_id"]:
        raise RuntimeError("Missing checkpoint acknowledgement for demo")
    result["commit"] = proof


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("seed", "stream", "fail-stream", "batch"))
    run(parser.parse_args().mode)
