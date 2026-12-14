"""One bounded replay of the fourteen RIPE NCC snapshots on Kubernetes."""

import csv
import io
import lzma
import os
from itertools import batched

from pyspark.sql import functions as F

from lake.client import s3_client
from messaging.config import KafkaConfig
from messaging.kafka_producer import KafkaProducer
from spark.streaming.kafka_source import read_snapshots

DAYS = 14


def seed(config):
    """Retry the first chunk of each day with the same key and a new Kafka offset."""
    kafka = producer(config, timeout=30)
    rows = retries = 0
    for day in range(1, DAYS + 1):
        for seq, (count, body) in enumerate(chunks(config.lake, day)):
            key = f"{day}:{seq}".encode()
            kafka.publish_bytes(config.snapshots_topic, key, body)
            if seq == 0:
                kafka.publish_bytes(config.snapshots_topic, key, body)
                retries += 1
            rows += count
        kafka.flush()
    return dict(rows=rows, messages=kafka.delivered, retries=retries)


def run(spark, config):
    """Keep deliveries in Bronze, daily observations in Silver and permission history in Gold."""
    lake = config.lake
    batches = write_bronze(spark, config)
    messages = sum(batch["messages"] for batch in batches)
    bronze = spark.read.parquet(lake.uri("bronze/part-*"))
    verify_offsets(bronze, messages, retries=DAYS)
    canonical(bronze).write.parquet(lake.uri("silver"))
    silver = spark.read.parquet(lake.uri("silver"))
    rows = silver.count()
    print("RPKI_SILVER", rows, flush=True)

    membership(silver).write.parquet(lake.uri("gold"))
    return dict(
        master=spark.sparkContext.master,
        batches=batches,
        offsets=messages,
        silver=rows,
        gold=spark.read.parquet(lake.uri("gold")).count(),
    )


def write_bronze(spark, config):
    """Write one directory per micro-batch and report completed offsets to Grafana."""
    lake = config.lake

    def store(frame, batch):
        if batch == 1 and os.getenv("RPKI_LOSE_EXECUTOR") == "true":
            frame = spark.createDataFrame(frame.rdd.mapPartitions(fault_window), frame.schema)
        frame.write.parquet(lake.uri(f"bronze/part-{batch}"))

    source = read_snapshots(spark, config).selectExpr(
        "topic",
        "partition as kafka_partition",
        "offset as kafka_offset",
        "string(key) as chunk",
        "string(value) as body",
    )
    query = (
        source.writeStream.foreachBatch(store)
        .option("checkpointLocation", str(config.checkpoint_dir))
        .trigger(availableNow=True)
        .start()
    )
    last = -1
    while not query.awaitTermination(1):
        progress = query.recentProgress
        if progress and progress[-1].batchId != last:
            last = progress[-1].batchId
            print("RPKI_READ", sum(p.numInputRows for p in progress), flush=True)
    batches = [
        dict(messages=p.numInputRows, ms=p.durationMs["triggerExecution"])
        for p in query.recentProgress
        if p.numInputRows
    ]
    print("RPKI_READ", sum(p["messages"] for p in batches), flush=True)
    return batches


def canonical(bronze):
    """Validate chunk identity before expanding the earliest copy of each key."""
    keys = bronze.groupBy("chunk").agg(
        F.min("kafka_offset").alias("kafka_offset"),
        F.countDistinct(F.sha2("body", 256)).alias("variants"),
    )
    if keys.where("variants != 1").take(1):
        raise ValueError("Conflicting RPKI chunk")
    selected = bronze.join(F.broadcast(keys), ["chunk", "kafka_offset"])
    return selected.selectExpr(
        "int(split(chunk, ':')[0]) as day_id", "explode(split(body, '\\n')) as line"
    ).selectExpr(
        "day_id",
        "bigint(substr(split(line, ',')[0], 3)) as asn",
        "split(line, ',')[1] as prefix",
        "int(split(line, ',')[2]) as max_length",
    )


def membership(silver):
    """Bit zero means present on Sep 1. OR makes repeated membership idempotent."""
    return silver.groupBy("asn", "prefix", "max_length").agg(
        F.expr("bit_or(shiftleft(1, day_id - 1))").alias("day_mask")
    )


def chunks(lake, day):
    """A Kafka message carries up to 1,000 (ASN, prefix, max length) rows."""
    key = lake.object_key(f"source/{day}.xz")
    with s3_client(lake).get_object(Bucket=lake.bucket, Key=key)["Body"] as body:
        archive = io.BytesIO(body.read())
    with lzma.open(archive, "rt") as stream:
        reader = csv.reader(stream, strict=True)
        if next(reader, [])[1:4] != ["ASN", "IP Prefix", "Max Length"]:
            raise ValueError("Unexpected RPKI schema")
        for group in batched(reader, 1000):
            yield len(group), "\n".join(",".join(row[1:4]) for row in group).encode()


def producer(config, timeout):
    from confluent_kafka import Producer

    settings = KafkaConfig(
        bootstrap_servers=config.bootstrap_servers,
        snapshots_topic=config.snapshots_topic,
        client_id="configstream-rpki",
        flush_timeout_seconds=timeout,
        delivery_timeout_ms=timeout * 1000,
    )
    client = Producer({**settings.producer_options(), "compression.type": "lz4"})
    return KafkaProducer(settings, client)


def verify_offsets(bronze, messages, *, retries=0):
    """A fresh, single-partition topic must contain offsets 0 through messages-1."""
    coverage = bronze.agg(
        F.count("*"),
        F.countDistinct("kafka_offset"),
        F.min("kafka_offset"),
        F.max("kafka_offset"),
        F.max("kafka_partition"),
        F.countDistinct("chunk"),
    ).first()
    if tuple(coverage) != (messages, messages, 0, messages - 1, 0, messages - retries):
        raise ValueError("Incomplete Kafka offset coverage or unexpected retry count")


def fault_window(rows):
    """Only the drill pauses the first attempt of one real Bronze task."""
    from time import sleep

    from pyspark import TaskContext

    attempt = TaskContext.get().attemptNumber()
    print(f"RPKI_BRONZE_ATTEMPT {attempt}", flush=True)
    if attempt == 0:
        sleep(15)
    yield from rows
