"""Compare physical plans on the 14 pinned RIPE NCC daily archives, offline."""

import argparse
import io
import json
import lzma
from collections import Counter
from contextlib import redirect_stdout
from hashlib import sha256
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter

import pyarrow as pa
import pyarrow.csv as csv
import pyarrow.parquet as pq
from pyspark.sql import Window
from pyspark.sql import functions as F

from spark.common.config import SparkConfig
from spark.common.runtime import create_session
from spark.competency.examples import scan_metrics

MANIFEST = Path("workloads/results/dataset-feasibility/rpki.json")


def prepare(source, root):
    """Retain one row per authorization. Keep a day column for the non-pruned control."""
    counts = {}
    for day, item in enumerate(json.loads(MANIFEST.read_text())["artifacts"], 1):
        archive = source / item["file"]
        if sha256(archive.read_bytes()).hexdigest() != item["sha256"]:
            raise ValueError(f"Source mismatch on day {day}")
        with lzma.open(archive) as stream:
            rows = csv.read_csv(stream, convert_options=csv.ConvertOptions(include_columns=["ASN"]))
        asns = rows["ASN"]
        counts[day] = Counter(asns.to_pylist())
        folder = root / "daily" / f"day={day}"
        folder.mkdir(parents=True)
        table = pa.table({"asn": asns, "observed": pa.repeat(day, len(asns))})
        pq.write_table(table, folder / "rows.parquet")
    watch = sorted(counts[1], key=lambda a: (-counts[1][a], a))[:100]
    pq.write_table(pa.table({"asn": watch}), root / "watch.parquet")
    return counts, watch


def daily_changes(facts, watch, start, prune):
    """Compare consecutive observed days for the same autonomous system."""
    selected = facts.where(F.col("observed") >= start)
    if prune:
        selected = selected.where(F.col("day") >= start)
    daily = selected.join(watch, "asn").groupBy("asn", "observed").count()
    window = Window.partitionBy("asn").orderBy("observed")
    return daily.withColumn("delta", F.col("count") - F.lag("count").over(window))


def expected(counts, watch, start):
    result = []
    for asn in watch:
        previous = None
        for day in sorted(counts):
            if day >= start and (value := counts[day][asn]):
                delta = None if previous is None else value - previous
                result.append((asn, day, value, delta))
                previous = value
    return sorted(result)


def measure(spark, root, counts, watch):
    facts = spark.read.parquet(str(root / "daily"))
    path = (root / "watch.parquet").as_uri()
    spark.sql(f"CREATE TABLE cohort USING PARQUET LOCATION '{path}'")
    spark.sql("ANALYZE TABLE cohort COMPUTE STATISTICS FOR COLUMNS asn")
    cohort = spark.table("cohort")
    reference = {day: expected(counts, watch, day) for day in (1, 8)}
    # Same last-week query in three plans, then full-window partition sensitivity.
    cases = [
        ("merge", 8, False, 4),
        ("broadcast", 8, False, 4),
        ("pruned", 8, True, 4),
        *(("full", 1, False, n) for n in (1, 2, 4, 8)),
    ]
    records = {}
    for round_id in range(6):
        for name, start, prune, partitions in cases[round_id:] + cases[:round_id]:
            spark.conf.set("spark.sql.shuffle.partitions", partitions)
            lookup = cohort.hint("merge") if name == "merge" else F.broadcast(cohort)
            frame = daily_changes(facts, lookup, start, prune)
            begin = perf_counter()
            rows = frame.collect()
            seconds = perf_counter() - begin
            if sorted(map(tuple, rows)) != reference[start]:
                raise ValueError("Spark disagrees with independent per-day counters")
            key = f"{name}-{partitions}"
            if not round_id:
                output = io.StringIO()
                with redirect_stdout(output):
                    frame.explain("formatted")
                plan = (
                    output.getvalue().replace(root.as_uri(), "file:DATA").replace(str(root), "DATA")
                )
                scans = [x["metrics"] for x in scan_metrics(frame)]
                files = max(x["numFiles"] for x in scans)
                join = "SortMergeJoin" if name == "merge" else "BroadcastHashJoin"
                if join not in plan or "Window" not in plan or files != (7 if prune else 14):
                    raise ValueError(f"Unexpected plan for {key}: {plan}")
                records[key] = dict(fact_files=files, plan=plan.splitlines(), seconds=[])
            else:
                records[key]["seconds"].append(round(seconds, 6))
        print(f"Completed round {round_id}", flush=True)
    for key, result in records.items():
        result["median_s"] = median(result["seconds"])
        if key.startswith("full"):
            result["rows_per_s"] = round(
                sum(c.total() for c in counts.values()) / result["median_s"]
            )
    return records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path(".cache/phase13"))
    parser.add_argument("--output", type=Path, default=Path(".cache/rpki-plans.json"))
    args = parser.parse_args()
    # Spark SQL can double-encode spaces in a warehouse URI under the project path.
    with TemporaryDirectory(prefix="rpki-", dir="/tmp") as tmp:
        root = Path(tmp).resolve()
        counts, watch = prepare(args.source, root)
        config = SparkConfig(master="local[2]", driver_memory="768m", runtime_dir=root / "spark")
        spark = create_session(config, kafka=False, profile="batch")
        try:
            spark.conf.set("spark.sql.adaptive.enabled", "false")
            spark.conf.set("spark.sql.cbo.enabled", "true")
            version = spark.version
            runs = measure(spark, root, counts, watch)
        finally:
            spark.stop()
    report = dict(
        source_sha256=sha256(MANIFEST.read_bytes()).hexdigest(),
        daily_rows=[c.total() for c in counts.values()],
        spark=version,
        master=config.master,
        heap=config.driver_memory,
        method="One warmup, five rotating rounds per case. Timed collect only. AQE off.",
        validation="All (ASN, day, count, lag difference) tuples matched independent counters.",
        runs=runs,
    )
    args.output.parent.mkdir(exist_ok=True, parents=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
