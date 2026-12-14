from collections import Counter

import pytest

from spark.common.config import SparkConfig
from spark.common.runtime import create_session
from spark.competency.rpki_plans import daily_changes, expected
from spark.rpki_job import canonical, membership, verify_offsets


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    config = SparkConfig(
        master="local[2]", driver_memory="768m", runtime_dir=tmp_path_factory.mktemp("rpki")
    )
    session = create_session(config, kafka=False)
    yield session
    session.stop()


def test_chunk_retry_survives_in_bronze_and_return_survives_in_gold(spark):
    a = "AS64496,192.0.2.0/24,24"
    b = "AS64497,198.51.100.0/24,24"
    bronze = spark.createDataFrame(
        [("1:0", 0, a), ("1:0", 1, a), ("2:0", 2, b), ("3:0", 3, a + "\n" + b)],
        ["chunk", "kafka_offset", "body"],
    )
    silver = canonical(bronze)
    assert silver.count() == 4
    assert {r.asn: r.day_mask for r in membership(silver).collect()} == {64496: 5, 64497: 6}
    conflict = spark.createDataFrame([("1:0", 4, b)], bronze.schema)
    with pytest.raises(ValueError, match="Conflicting"):
        canonical(bronze.union(conflict))


def test_pruned_and_unpruned_queries_match_independent_counts(spark):
    rows = [("A", 1, 1), ("A", 2, 2), ("B", 2, 2), ("A", 3, 3), ("A", 3, 3)]
    facts = spark.createDataFrame(rows, ["asn", "day", "observed"])
    watch = spark.createDataFrame([("A",)], ["asn"])
    counts = {i: Counter(a for a, d, _ in rows if d == i) for i in range(1, 4)}
    for prune in [True, False]:
        assert (
            sorted(daily_changes(facts, watch, 2, prune).collect())
            == expected(counts, ["A"], 2)
            == [("A", 2, 1, None), ("A", 3, 2, 1)]
        )


def test_bronze_distinguishes_application_retries_from_missing_offsets(spark):
    columns = ["kafka_partition", "kafka_offset", "chunk"]
    deliveries = [(0, 0, "1:0"), (0, 1, "1:0"), (0, 2, "1:1")]
    bronze = spark.createDataFrame(deliveries, columns)
    verify_offsets(bronze, 3, retries=1)
    with pytest.raises(ValueError, match="retry count"):
        verify_offsets(bronze, 3)
    gap = spark.createDataFrame([deliveries[0], deliveries[2], deliveries[2]], columns)
    with pytest.raises(ValueError, match="offset coverage"):
        verify_offsets(gap, 3, retries=1)
