"""One bounded replay of the fourteen RIPE NCC snapshots on Kubernetes."""

import csv
import io
import lzma
import os
from itertools import batched

from pyspark.sql import functions as F

from lake.client import s3_client
from spark.streaming.kafka_source import read_snapshots


def seed(config):
    from confluent_kafka import Producer

    lake = config.lake
    client = s3_client(lake)
    producer = Producer(
        {
            "bootstrap.servers": config.bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "lz4",
        }
    )
    errors = []

    def delivered(error, _):
        if error:
            errors.append(str(error))

    rows = messages = retries = 0
    for day in range(1, 15):
        key = lake.object_key(f"source/{day}.xz")
        with client.get_object(Bucket=lake.bucket, Key=key)["Body"] as body:
            archive = io.BytesIO(body.read())
        with lzma.open(archive, "rt") as stream:
            reader = csv.reader(stream, strict=True)
            if next(reader)[1:4] != ["ASN", "IP Prefix", "Max Length"]:
                raise ValueError("Unexpected RPKI schema")
            for seq, chunk in enumerate(batched(reader, 1000)):
                value = "\n".join(",".join(row[1:4]) for row in chunk)
                rows += len(chunk)
                # A deliberate application retry has the same key but a new broker offset.
                for _ in range(2 if seq == 0 else 1):
                    producer.produce(
                        config.snapshots_topic, value, key=f"{day}:{seq}", on_delivery=delivered
                    )
                    producer.poll(0)
                    messages += 1
                retries += int(seq == 0)
        if producer.flush(30) or errors:
            raise RuntimeError(f"Kafka delivery failed on day {day}")
    return dict(rows=rows, messages=messages, retries=retries)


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


def fault_window(rows):
    """Only the drill pauses the first attempt of one real Bronze task."""
    from time import sleep

    from pyspark import TaskContext

    attempt = TaskContext.get().attemptNumber()
    print(f"RPKI_BRONZE_ATTEMPT {attempt}", flush=True)
    if attempt == 0:
        sleep(15)
    yield from rows


def run(spark, config):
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
    n = sum(p["messages"] for p in batches)
    print("RPKI_READ", n, flush=True)
    bronze = spark.read.parquet(*[lake.uri(f"bronze/part-{i}") for i in range(len(batches))])
    offsets = bronze.agg(
        F.count("*"),
        F.countDistinct("kafka_offset"),
        F.min("kafka_offset"),
        F.max("kafka_offset"),
        F.max("kafka_partition"),
        F.countDistinct("chunk"),
    ).first()
    if tuple(offsets) != (n, n, 0, n - 1, 0, n - 14):
        raise ValueError("Incomplete Kafka offset coverage or duplicate keys")
    canonical(bronze).write.parquet(lake.uri("silver"))
    silver = spark.read.parquet(lake.uri("silver"))
    membership(silver).write.parquet(lake.uri("gold"))
    gold = spark.read.parquet(lake.uri("gold"))
    return dict(
        master=spark.sparkContext.master,
        batches=batches,
        offsets=n,
        silver=silver.count(),
        gold=gold.count(),
    )
