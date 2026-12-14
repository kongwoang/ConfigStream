"""Owned Kubernetes demonstration adapter; semantic processing remains in ConfigStream."""

import argparse
import json
import os
import socket
from contextlib import suppress
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path

from spark.common.config import SparkConfig
from spark.common.runtime import create_session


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


def run(mode):
    config = SparkConfig.from_env()
    if config.lake is None:
        raise ValueError("Kubernetes demonstration requires the committed lake")
    wait_for_lake(config.lake)
    rpki = os.environ.get("CONFIGSTREAM_WORKLOAD") == "rpki"
    if rpki:
        from spark import rpki_job

        if mode == "seed":
            return emit("kafka", **rpki_job.seed(config))
    if mode == "seed":
        return seed(config)
    streaming = mode in {"stream", "fail-stream"}
    session = create_session(config, from_submit=True, kafka=streaming)
    try:
        if os.getenv("CONFIGSTREAM_WORKLOAD") == "rpki-load":
            from spark import rpki_load

            return emit("load", **rpki_load.run(session, config))
        if rpki:
            return emit("rpki", **rpki_job.run(session, config))
        if streaming:
            stream(session, config, fail=mode == "fail-stream")
        elif mode == "roles":
            from roles import run_roles

            run_roles(session, config, evidence_dir())
        else:
            batch(session, config, mode)
    finally:
        session.stop()
        # A blocked JVM accept() can outlive the Python driver on this Lima kernel.
        # Wake that listener after shutdown without overriding the job's exit status.
        gateway = session.sparkContext._gateway
        port = gateway.gateway_parameters.port
        gateway.shutdown()
        with suppress(OSError):
            socket.create_connection(("127.0.0.1", port), timeout=1).close()


def fixture_id(config):
    # Keep the initial fixture intact. Each replay has its own device and document IDs.
    _, demo, suffix = config.snapshots_topic.partition(".demo-")
    return f"demo-{suffix}" if demo else "k8s-owned"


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
    if not 1 <= copies <= 1000 or (copies > 1 and ".demo-" not in config.snapshots_topic):
        raise ValueError("Duplicate load requires an isolated demo topic and 1..1000 copies")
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

    if config.search is not None:
        from search.client import initialize_indices

        initialize_indices(config.search)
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


def batch(session, config, mode):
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
    if ".demo-" in config.snapshots_topic:
        raw = read_committed(session, config.lake, "raw/snapshots", query_id=query_id)
        check_delivery(raw, config, result)
        emit("verified", changed=pairs[0].changed, **result)
    (evidence_dir() / "batch-result.json").write_text(json.dumps(result))
    if mode == "integrity":
        from integrity import run as check_integrity

        report = check_integrity(session, config.lake, query_id)
        (evidence_dir() / "integrity-result.json").write_text(json.dumps(report))
    if config.search is not None:
        from search.reindex import rebuild

        rebuild(session, config.lake, config.search, query_id=query_id)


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
    parser.add_argument(
        "mode", choices=("seed", "stream", "fail-stream", "batch", "roles", "integrity")
    )
    run(parser.parse_args().mode)
