"""Paced Kafka deliveries with a running Spark Bronze sink. No mart is published."""

import json
import os
from itertools import islice
from time import monotonic, sleep

from spark.rpki_job import chunks, producer, verify_offsets
from spark.streaming.kafka_source import read_snapshots

RATES = (200, 500, 800)
SECONDS = 10


def run(spark, config):
    # Reuse the first 100 real chunks for bounded, comparable pulses.
    bodies = [body for _, body in islice(chunks(config.lake, 1), 100)]
    kafka = producer(config, timeout=10)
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
            kafka.publish_bytes(topic, str(sent).encode(), bodies[sent % len(bodies)])
            sent += 1
            if (tick + 1) % rate == 0:
                kafka.flush()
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
    bronze = spark.read.parquet(root + "/part-*").selectExpr(
        "partition as kafka_partition", "offset as kafka_offset", "key as chunk"
    )
    verify_offsets(bronze, sent)
    return dict(offsets=sent, seconds_per_trial=SECONDS, warmup=10, trials=trials)
