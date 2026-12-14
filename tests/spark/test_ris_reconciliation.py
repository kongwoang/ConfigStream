import json
from hashlib import sha256

import pytest

from analytics.ris import COLUMNS, bounded_projection, event_schema, reconciliation_input
from spark.common.config import SparkConfig
from spark.common.runtime import create_session


@pytest.fixture(scope="module")
def final_session(tmp_path_factory):
    session = create_session(
        SparkConfig(
            runtime_dir=tmp_path_factory.mktemp("ris-finalization"),
            driver_memory="2g",
            master="local[2]",
        ),
        kafka=False,
    )
    yield session
    session.stop()


def frame(session, rows):
    return session.createDataFrame(rows, event_schema())


def test_exact_equivalence_and_digest(final_session, ris_rows):
    rows = ris_rows
    expected = frame(final_session, rows)
    actual = frame(final_session, [*rows, *reversed(rows)]).repartition(3)
    metrics = {}
    with bounded_projection(actual, expected, partitions=4, metrics=metrics) as new:
        assert new.count() == 4
        digest = sha256()
        for row in new.orderBy("logical_record_id").collect():
            digest.update(
                json.dumps(row.asDict(), sort_keys=True, separators=(",", ":")).encode() + b"\n"
            )
        assert (
            digest.hexdigest() == "4a4c5f1bc228e15f37f852d0e70df5fb87e6c80f35504194aa87d51c5ee5479a"
        )
        assert not new.exceptAll(expected).count()
    assert metrics["counts"] == {"accepted": 4}
    plan = reconciliation_input(actual, expected, 4)._jdf.queryExecution().executedPlan().toString()
    assert "Sort" in plan and "hashpartitioning(logical_record_id" in plan
    assert "HashAggregate" not in plan


@pytest.mark.parametrize("case", ["missing", "extra", "conflict", "wrong_artifact"])
def test_rejects_invalid_projection(final_session, ris_rows, case):
    rows = ris_rows
    expected = frame(final_session, rows)
    values = rows[:-1] if case == "missing" else [*rows]
    if case != "missing":
        field, value = {
            "extra": ("logical_record_id", "f" * 64),
            "conflict": ("attribute_digest", "c" * 64),
            "wrong_artifact": ("artifact_sha256", "b" * 64),
        }[case]
        values.append({**rows[0], field: value})
    actual = frame(final_session, values).repartition(3, "artifact_sha256")
    with pytest.raises(ValueError):
        with bounded_projection(actual, expected, partitions=4):
            pytest.fail("invalid projection accepted")


def test_skewed_equal_fingerprints_and_distant_retry(final_session, ris_rows):
    from pyspark.sql import functions as functions

    rows = ris_rows
    seed = frame(final_session, rows[:1])
    expected = (
        final_session.range(10000)
        .crossJoin(seed)
        .withColumn("logical_record_id", functions.sha2(functions.col("id").cast("string"), 256))
        .select(*COLUMNS)
    )
    actual = expected.unionByName(expected.limit(1)).repartition(2)
    with bounded_projection(actual, expected, partitions=8) as result:
        assert result.count() == 10000
        assert result.select("content_fingerprint").distinct().count() == 1


def test_partition_limits(final_session, ris_rows):
    rows = ris_rows
    expected = frame(final_session, rows)
    for invalid in (True, 0, 1, 257):
        with pytest.raises(ValueError, match="partition bound"):
            reconciliation_input(expected, expected, invalid)
