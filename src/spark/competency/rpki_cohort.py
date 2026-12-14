"""Daily counts and peak-to-trough ranges for the 100 busiest ASNs on day one."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import LongType

from spark.common.config import SparkConfig
from spark.common.runtime import create_session
from spark.competency.rpki_plans import prepare


@F.pandas_udf(LongType())
def spread(values: pd.Series) -> int:
    """Difference between the busiest and quietest day, including absent days."""
    return int(values.max() - values.min())


def measure(spark, root, counts, watch):
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    for table in ("daily", "watch"):
        source = spark.read.parquet(str(root / (table if table == "daily" else "watch.parquet")))
        source.write.bucketBy(8, "asn").sortBy("asn").option(
            "path", str(root / f"buckets-{table}")
        ).saveAsTable(table)
    joined = spark.table("daily").hint("merge").join(spark.table("watch").hint("merge"), "asn")
    plan = joined._jdf.queryExecution().executedPlan().toString()
    if plan.count("Bucketed: true") != 2 or "Exchange" in plan:
        raise ValueError(f"Expected two aligned bucket scans: {plan}")

    days = list(counts)
    wide = joined.groupBy("asn").pivot("observed", days).count().fillna(0)
    long = wide.unpivot(["asn"], list(map(str, days)), "day", "n")
    reference = {(a, str(d)): counts[d][a] for a in watch for d in days}

    def read():
        start = perf_counter()
        rows = long.collect()
        ms = round((perf_counter() - start) * 1000, 2)
        if len(rows) != len(reference) or {(r.asn, r.day): r.n for r in rows} != reference:
            raise ValueError("Daily counts disagree with the archive")
        return ms

    cold = read()
    long.cache()
    try:
        fill = read()
        hits = [read() for _ in range(3)]
        rows = long.groupBy("asn").agg(spread("n").alias("delta")).collect()
        actual = {r.asn: r.delta for r in rows}
        for a in watch:
            series = [counts[d][a] for d in days]
            if actual[a] != max(series) - min(series):
                raise ValueError("Wrong daily range")
    finally:
        long.unpersist()
    return dict(
        rows=sum(c.total() for c in counts.values()),
        daily_cells=len(reference),
        buckets_per_table=8,
        join_plan=plan.replace(str(root), "DATA").splitlines(),
        collect_ms=dict(first=cold, materialize=fill, cached=hits),
        spread_by_asn=dict(sorted(actual.items())),
    )


def main():
    with TemporaryDirectory(prefix="cohort-", dir="/tmp") as tmp:
        root = Path(tmp).resolve()
        counts, watch = prepare(Path(".cache/phase13"), root)
        config = SparkConfig(master="local[2]", driver_memory="768m", runtime_dir=root / "spark")
        spark = create_session(config, kafka=False, profile="batch")
        try:
            spark.conf.set("spark.sql.shuffle.partitions", "4")
            result = measure(spark, root, counts, watch)
            version = spark.version
        finally:
            spark.stop()
        result.update(
            spark=version,
            master=config.master,
            heap=config.driver_memory,
            method="Cache the unpivoted cohort. Bucket writes excluded. Timed collect only.",
        )
        Path(".cache/rpki-cohort.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
