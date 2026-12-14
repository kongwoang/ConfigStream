"""Reconcile RIPE RIS occurrences against a reference without buffering duplicate groups."""

from contextlib import contextmanager
from itertools import groupby
from operator import itemgetter
from time import monotonic

# The first field is the sort key. Verify every other field, including source coordinates.
COLUMNS = (
    "logical_record_id",
    "artifact_sha256",
    "provenance_manifest_id",
    "byte_offset",
    "all_record_index",
    "expansion_ordinal",
    "source_seconds",
    "source_microseconds",
    "timestamp_precision",
    "peer_asn",
    "peer_ip",
    "action",
    "afi",
    "safi",
    "prefix",
    "path_id",
    "attribute_digest",
    "content_fingerprint",
)


def event_schema():
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    integers = {
        "byte_offset",
        "all_record_index",
        "expansion_ordinal",
        "source_seconds",
        "source_microseconds",
        "peer_asn",
        "afi",
        "safi",
        "path_id",
    }
    return StructType(
        [
            StructField(
                name,
                LongType() if name in integers else StringType(),
                name in {"source_microseconds", "path_id"},
            )
            for name in COLUMNS
        ]
    )


def reconcile_sorted(rows):
    """Compare consecutive rows with one exemplar, even for very large retry groups."""
    previous = None
    for identity, group in groupby(rows, key=itemgetter(0)):
        if not isinstance(identity, str):
            raise ValueError("RIS invalid reconciliation input")
        if previous is not None and identity < previous:
            raise ValueError("RIS reconciliation requires sorted identities")
        previous = identity
        exemplar = None
        origins = set()
        conflict = False
        for row in group:
            projection, origin = tuple(row[:-1]), row[-1]
            if origin not in (0, 1):
                raise ValueError("RIS invalid reconciliation input")
            origins.add(origin)
            if exemplar is None:
                exemplar = projection
            elif exemplar != projection:
                conflict = True

        if conflict:
            status = "conflict"
        elif 0 not in origins:
            status = "missing"
        elif 1 not in origins:
            status = "unexpected"
        else:
            status = "accepted"
        yield (*exemplar, status)


def reconciliation_input(actual, expected, partitions=64):
    """Co-locate each identity across both inputs, including incorrect artifact bindings."""
    from pyspark.sql import functions as functions

    if type(partitions) is not int or not 2 <= partitions <= 256:
        raise ValueError("RIS reconciliation partition bound")
    tagged = (
        actual.select(*COLUMNS)
        .withColumn("_origin", functions.lit(0))
        .unionByName(expected.select(*COLUMNS).withColumn("_origin", functions.lit(1)))
    )
    return tagged.repartition(partitions, "logical_record_id").sortWithinPartitions(
        "logical_record_id"
    )


@contextmanager
def bounded_projection(actual, expected, *, complete=True, partitions=64, metrics=None):
    """Exact full-row comparison with spillable sorting and disk-only validated output."""
    from pyspark import StorageLevel
    from pyspark.sql.types import StringType, StructField, StructType

    began = monotonic()
    ordered = reconciliation_input(actual, expected, partitions)
    schema = StructType([*event_schema().fields, StructField("_status", StringType(), False)])
    checked = actual.sparkSession.createDataFrame(
        ordered.rdd.mapPartitions(reconcile_sorted), schema
    ).persist(StorageLevel.DISK_ONLY)
    try:
        counts = {row._status: row["count"] for row in checked.groupBy("_status").count().collect()}
        if metrics is not None:
            metrics.update(
                partitions=partitions,
                counts=counts,
                reconciliation_seconds=monotonic() - began,
            )
        if counts.get("conflict", 0):
            raise ValueError("RIS occurrence identity conflict")
        if counts.get("unexpected", 0):
            raise ValueError("RIS unexpected/conflicting source projection")
        if complete and counts.get("missing", 0):
            raise ValueError("RIS missing source occurrences")
        yield checked.where("_status = 'accepted'").select(*COLUMNS)
    finally:
        checked.unpersist(blocking=True)
