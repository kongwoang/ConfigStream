"""Build read-only analytical projections from one validated Spark commit."""

import json
from hashlib import sha256
from time import perf_counter
from uuid import uuid4

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.types import StringType

from lake.client import load_commit, s3_client
from search.mappings import FIELDS

COLUMNS = {
    "deliveries": ("kafka_topic", "kafka_partition", "kafka_offset"),
    "snapshots": FIELDS["snapshots"],
    "diffs": FIELDS["diffs"],
}
OFFSETS = """
SELECT count(*), count(DISTINCT (kafka_partition, kafka_offset)),
       min(kafka_offset), max(kafka_offset), min(kafka_topic), max(kafka_topic)
FROM deliveries
"""


def read_inputs(lake, batch):
    proof = batch["commit"]
    commit = load_commit(lake, proof["query_id"], proof["batch_id"])
    digest = sha256(json.dumps(commit, sort_keys=True).encode()).hexdigest()
    if digest != proof["manifest_sha256"]:
        raise ValueError("Spark manifest changed")
    client = s3_client(lake)
    frames = {}
    for name, columns in COLUMNS.items():
        dataset = "raw/snapshots" if name == "deliveries" else "processed/" + name
        prefix = commit["datasets"][dataset].removeprefix(f"s3a://{lake.bucket}/")
        if not prefix.startswith(lake.prefix + "/"):
            raise ValueError("Foreign data prefix")
        chunks = []
        for file in commit["files"][dataset]:
            key = prefix + "/" + file["path"]
            with client.get_object(Bucket=lake.bucket, Key=key)["Body"] as body:
                data = body.read()
            if sha256(data).hexdigest() != file["sha256"]:
                raise ValueError("Corrupt Spark output")
            chunks.append(
                pq.read_table(
                    pa.BufferReader(data), columns=list(columns), coerce_int96_timestamp_unit="us"
                )
            )
        frames[name] = pa.concat_tables(chunks)
    if [len(frame) for frame in frames.values()] != [batch["raw_rows"], 2, 1]:
        raise ValueError("Unexpected demo cardinality")
    return frames


def create_catalog(lake):
    # Each attempt has a private warehouse. Only a completed set of metadata files is published.
    warehouse = f"s3://{lake.bucket}/{lake.prefix}/warehouse/{uuid4().hex}"
    catalog = SqlCatalog(
        "demo",
        uri="sqlite://",
        warehouse=warehouse,
        **{
            "s3.endpoint": lake.endpoint,
            "s3.region": lake.region,
            "s3.access-key-id": lake.access_key,
            "s3.secret-access-key": lake.secret_key,
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
        },
    )
    catalog.create_namespace("lab")
    return catalog


def write_tables(lake, frames):
    catalog = create_catalog(lake)
    locations = {}
    for name, frame in frames.items():
        schema = frame.drop(["normalization_version"]) if name == "snapshots" else frame
        table = catalog.create_table(f"lab.{name}", schema=schema.schema)
        if name == "snapshots":
            ordered = schema.sort_by("version")
            table.append(ordered.slice(0, 1))
            first = table.current_snapshot().snapshot_id
            table.append(ordered.slice(1))
            before = len(list(table.scan().plan_files()))
            with table.update_schema() as update:
                update.add_column("normalization_version", StringType())
            # Rewrite the two small files with the original normalization metadata restored.
            table.overwrite(frame)
            after = len(list(table.scan().plan_files()))
            old = table.scan(snapshot_id=first).to_arrow()
            if old["version"].to_pylist() != [1] or (before, after) != (2, 1):
                raise ValueError("Time travel or compaction failed")
            history = dict(
                first_snapshot=first,
                first_versions=[1],
                files=[before, after],
                added_column="normalization_version",
            )
        else:
            table.append(frame)
        if not table.scan().to_arrow().select(frame.column_names).equals(frame):
            raise ValueError(f"Iceberg readback failed for {name}")
        locations[name] = table.metadata_location
    return {"metadata": locations, "history": history}


def build(lake, run):
    frames = read_inputs(lake, run["stages"][-1])
    with duckdb.connect(config={"threads": 2}) as db:
        db.register("deliveries", frames["deliveries"])
        started = perf_counter()
        counts = list(db.execute(OFFSETS).fetchone())
        seconds = round(perf_counter() - started, 4)
    n, topic = run["stages"][0]["acknowledged"], run["stages"][0]["topic"]
    if counts != [n, n, 0, n - 1, topic, topic]:
        raise ValueError("DuckDB offset check failed")
    return {**write_tables(lake, frames), "offset_check": counts, "duckdb_seconds": seconds}
