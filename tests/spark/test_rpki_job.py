import io
import lzma
from collections import Counter
from unittest.mock import Mock, call

import pytest

from lake.config import LakeConfig
from spark import rpki_job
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


def test_seed_retries_only_first_chunk_of_each_day(monkeypatch):
    lake = LakeConfig("test", "test")
    config = SparkConfig(lake=lake)
    row = b"AS64496,192.0.2.0/24,24"
    archive = lzma.compress(b"URI,ASN,IP Prefix,Max Length\n" + (b"test," + row + b"\n") * 1001)
    storage = Mock()
    storage.get_object.side_effect = lambda **kw: {"Body": io.BytesIO(archive)}
    kafka = Mock()
    kafka.publish_bytes.side_effect = lambda *args: setattr(
        kafka, "delivered", kafka.publish_bytes.call_count
    )
    monkeypatch.setattr(rpki_job, "s3_client", lambda lake: storage)
    monkeypatch.setattr(rpki_job, "producer", lambda config, timeout: kafka)

    assert rpki_job.seed(config) == {"rows": 14014, "messages": 42, "retries": 14}
    assert kafka.flush.call_count == 14
    for day in range(1, 15):
        first = call(config.snapshots_topic, f"{day}:0".encode(), b"\n".join([row] * 1000))
        last = call(config.snapshots_topic, f"{day}:1".encode(), row)
        assert kafka.publish_bytes.call_args_list[3 * (day - 1) : 3 * day] == [first, first, last]
        assert storage.get_object.call_args_list[day - 1] == call(
            Bucket=lake.bucket, Key=f"source/{day}.xz"
        )


def test_rejects_changed_archive_header(monkeypatch):
    storage = Mock()
    storage.get_object.return_value = {"Body": io.BytesIO(lzma.compress(b"URI,ASN,Max Length\n"))}
    monkeypatch.setattr(rpki_job, "s3_client", lambda lake: storage)
    with pytest.raises(ValueError, match="Unexpected RPKI schema"):
        list(rpki_job.chunks(LakeConfig("test", "test"), 1))
