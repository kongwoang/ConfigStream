import csv
from collections import Counter

import pytest

from analytics.terrads import DATA, analyze, lineage
from spark.common.config import SparkConfig
from spark.common.runtime import create_session


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    config = SparkConfig(master="local[2]", runtime_dir=tmp_path_factory.mktemp("graph"))
    session = create_session(config, kafka=False, profile="batch")
    yield session
    session.stop()


def test_terrads_matches_independent_linear_chain_counts(spark, tmp_path):
    with (DATA / "ground-truth-edges.csv").open() as stream:
        lengths = Counter(row["asset_id"] for row in csv.DictReader(stream))
    result = analyze(spark, tmp_path)
    profiles = spark.read.parquet(str(tmp_path / "profiles"))
    totals = profiles.selectExpr("count(*)", "count(distinct repo_id)", "sum(assets)").first()
    assert tuple(totals) == (375, 375, 6505)
    assert result["graph"] == {
        "edges": sum(lengths.values()),
        "vertices": sum(lengths.values()) + len(lengths),
        "triples": sum(length - 1 for length in lengths.values()),
        "histories_with_triples": sum(length > 1 for length in lengths.values()),
        "cross_asset": 0,
    }
    clusters = result["clusters"]
    assert -1 <= clusters["silhouette"] <= 1
    assert len(clusters["groups"]) == 3
    assert sum(group["repositories"] for group in clusters["groups"]) == 375


def test_reused_vertex_exposes_cross_asset_path(spark):
    links = spark.createDataFrame(
        [("router-a", "a1", "same"), ("router-b", "same", "b2")],
        ["asset_id", "old_snapshot_id", "new_snapshot_id"],
    )
    assert lineage(links)["cross_asset"] == 1
