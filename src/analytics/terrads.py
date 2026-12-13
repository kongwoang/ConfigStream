"""Describe change patterns using only the checked-in TerraDS metadata."""

import json
import os
from hashlib import sha256
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

from spark.common.config import SparkConfig
from spark.common.runtime import create_session

DATA = Path("workloads/results/terrads")


def lineage(edges):
    """A two-hop path represents three consecutive snapshots in one file history."""
    from graphframes import GraphFrame

    links = edges.selectExpr("asset_id", "old_snapshot_id AS src", "new_snapshot_id AS dst")
    nodes = links.selectExpr("src AS id").union(links.selectExpr("dst AS id")).distinct()
    graph = GraphFrame(nodes, links)
    paths = graph.find("(a)-[x]->(b); (b)-[y]->(c)")
    counts = paths.agg(
        F.count("*").alias("triples"),
        F.countDistinct("x.asset_id").alias("histories_with_triples"),
        F.count_if(F.col("x.asset_id") != F.col("y.asset_id")).alias("cross_asset"),
    ).first()
    return dict(vertices=nodes.count(), edges=links.count(), **counts.asDict())


def cluster_repositories(repositories, output=None):
    """Separate repository size, revision density and mean snapshot size."""
    profiles = repositories.filter("accepted = 1").selectExpr(
        "id", "assets", "revisions / assets AS depth", "bytes / revisions AS size"
    )
    features = profiles.select(
        "*", *(F.log1p(c).alias("log_" + c) for c in ("assets", "depth", "size"))
    )
    pipeline = Pipeline(
        stages=[
            VectorAssembler(inputCols=["log_assets", "log_depth", "log_size"], outputCol="raw"),
            StandardScaler(inputCol="raw", outputCol="features", withMean=True),
            KMeans(k=3, seed=42, maxIter=30),
        ]
    )
    assigned = pipeline.fit(features).transform(features).cache()
    try:
        if output:
            assigned.selectExpr(
                "cast(id as bigint) as repo_id",
                "cast(assets as bigint) as assets",
                "depth",
                "size as mean_bytes",
                "prediction",
            ).write.parquet(str(output / "profiles"))
        score = ClusteringEvaluator().evaluate(assigned)
        groups = (
            assigned.groupBy("prediction")
            .agg(
                F.count("*").alias("repositories"),
                F.round(F.avg("assets"), 2).alias("files"),
                F.round(F.avg("depth"), 2).alias("versions_per_file"),
                F.round(F.avg("size"), 2).alias("bytes_per_version"),
            )
            .orderBy("files")
        )
        return dict(silhouette=round(score, 6), groups=[row.asDict() for row in groups.collect()])
    finally:
        assigned.unpersist()


def analyze(spark, output=None):
    edges = DATA / "ground-truth-edges.csv"
    summary = json.loads((DATA / "ground-truth-summary.json").read_text())
    if sha256(edges.read_bytes()).hexdigest() != summary["sha256"]:
        raise ValueError("TerraDS edge ledger changed")
    reader = spark.read.option("header", True).option("mode", "FAILFAST")
    graph = lineage(reader.csv(str(edges)))
    repos = DATA / "repository-summary.csv"
    clusters = cluster_repositories(reader.csv(str(repos), inferSchema=True), output)
    return dict(
        graph=graph,
        clusters=clusters,
        sources={p.name: sha256(p.read_bytes()).hexdigest() for p in (edges, repos)},
    )


if __name__ == "__main__":
    session = create_session(SparkConfig(master="local[2]"), kafka=False, profile="batch")
    try:
        location = os.getenv("TERRADS_OUTPUT")
        output = Path(location) if location else None
        summary = json.dumps(analyze(session, output), indent=2)
        if output:
            (output / "spark.json").write_text(summary + "\n")
        print(summary)
    finally:
        session.stop()
