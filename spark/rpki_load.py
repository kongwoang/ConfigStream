"""Paced Kafka deliveries with a running Spark Bronze sink. No mart is published."""

import csv
import io
import json
import lzma
import os
from itertools import batched, islice
from time import monotonic, sleep

from confluent_kafka import Producer
from pyspark.sql import functions as F

from lake.client import s3_client
from spark.streaming.kafka_source import read_snapshots

RATES = (200, 500, 800)
SECONDS = 10


def payloads(lake):
    """Cycle through 100 real chunks so disk and producer memory stay bounded."""
    with s3_client(lake).get_object(Bucket=lake.bucket, Key=lake.object_key("source/1.xz"))[
        "Body"
    ] as body:
        raw = io.BytesIO(body.read())
    with lzma.open(raw, "rt") as stream:
        reader = csv.reader(stream, strict=True)
        next(reader)
        for chunk in islice(batched(reader, 1000), 100):
            yield "\n".join(",".join(r[1:4]) for r in chunk).encode()


def run(spark, config):
    bodies = list(payloads(config.lake))
    producer = Producer(
        {
            "bootstrap.servers": config.bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "lz4",
        }
    )
    topic = config.snapshots_topic
    root = config.lake.uri("bronze")
    # Split the same Kafka partition into two offset ranges in both scaling trials.
    scale = os.getenv("RPKI_SCALE")
    rates = (800,) if scale else RATES
    stream = read_snapshots(spark, config, min_partitions=2 if scale else 1).select(
        "key", "value", "partition", "offset"
    )
    query = (
        stream.writeStream.option("checkpointLocation", str(config.checkpoint_dir))
        .trigger(processingTime="1 second")
        .foreachBatch(lambda frame, batch: frame.write.parquet(f"{root}/part-{batch}"))
        .start()
    )
    sent = 0
    errors = []

    def delivered(error, _):
        if error:
            errors.append(str(error))

    def pending():
        if not query.isActive:
            raise RuntimeError(f"Stream stopped: {query.exception()}")
        progress = query.lastProgress
        end = json.loads(progress.json)["sources"][0]["endOffset"] if progress else None
        lag = sent - (end or {}).get(topic, {}).get("0", 0)
        print(f"RPKI_LAG {lag}", flush=True)
        return lag

    def pulse(rate, seconds):
        nonlocal sent
        start = monotonic()
        series = []
        for tick in range(rate * seconds):
            sleep(max(0, start + (tick + 1) / rate - monotonic()))
            producer.produce(
                topic, bodies[sent % len(bodies)], key=str(sent), on_delivery=delivered
            )
            sent += 1
            if (tick + 1) % rate == 0:
                if producer.flush(10) or errors:
                    raise RuntimeError("Kafka delivery failed")
                series.append(pending())
        elapsed = monotonic() - start
        while pending():
            if monotonic() - start > seconds + 75:
                raise TimeoutError("Bronze did not catch up")
            sleep(0.2)
        return dict(
            target=rate,
            actual=round(rate * seconds / elapsed, 2),
            pending=series,
            drain_s=round(monotonic() - start - elapsed, 2),
        )

    try:
        pulse(10, 1)
        trials = []
        for i in range(3):
            for rate in rates[i:] + rates[:i]:
                trial = pulse(rate, SECONDS)
                print("PULSE", trial, flush=True)
                trials.append(trial)
    finally:
        query.stop()
    checks = (
        spark.read.parquet(root + "/part-*")
        .agg(
            F.count("*"),
            F.countDistinct("offset"),
            F.min("offset"),
            F.max("offset"),
            F.max("partition"),
        )
        .first()
    )
    if tuple(checks) != (sent, sent, 0, sent - 1, 0):
        raise ValueError("Incomplete Bronze output")
    return dict(offsets=sent, seconds_per_trial=SECONDS, warmup=10, trials=trials)
