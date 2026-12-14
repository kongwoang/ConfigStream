"""Read-only check of every Gold identity against the independent SQLite oracle."""

import argparse
import json
import re
from hashlib import sha256
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from rpki_demo import dedicated_cluster, minio

from lake.client import s3_client
from workloads.rpki_oracle import encoded_tuple, set_checksum

ORACLE = Path(__file__).resolve().parents[2] / "workloads/results/phase17"


def read_members(lake):
    client = s3_client(lake)
    pages = client.get_paginator("list_objects_v2")
    for page in pages.paginate(Bucket=lake.bucket, Prefix=lake.object_key("gold/part-")):
        for item in page.get("Contents", []):
            if not item["Key"].endswith(".parquet"):
                continue
            with client.get_object(Bucket=lake.bucket, Key=item["Key"])["Body"] as body:
                table = pq.read_table(pa.BufferReader(body.read()))
            for batch in table.to_batches(max_chunksize=2048):
                for row in batch.to_pylist():
                    if not 0 < row["day_mask"] < 2**14:
                        raise ValueError("Invalid membership mask")
                    yield (
                        encoded_tuple("ripencc.tal", row["asn"], row["prefix"], row["max_length"]),
                        row["day_mask"],
                    )


def transition_digest(members, day):
    digest = sha256(b"rpki-transition-members-v1\n")
    # Read two adjacent bits. 10 means newly present, 01 means newly absent.
    for action, bits in ((b"add:", 2), (b"remove:", 1)):
        for encoding, mask in members:
            if (mask >> (day - 1)) & 3 == bits:
                payload = action + encoding
                digest.update(len(payload).to_bytes(4, "big"))
                digest.update(payload)
    return digest.hexdigest()


def audit(lake):
    members = sorted(read_members(lake))
    if not members or len({key for key, _ in members}) != len(members):
        raise ValueError("Empty or duplicate Gold identities")
    daily = [set_checksum((key,) for key, mask in members if mask & (1 << i)) for i in range(14)]
    changes = [transition_digest(members, i) for i in range(1, 14)]
    reference = json.loads((ORACLE / "oracle-daily-states.json").read_text())["days"]
    deltas = json.loads((ORACLE / "oracle-transitions.json").read_text())["boundaries"]
    if daily != [day["set_digest"] for day in reference]:
        raise ValueError("Daily identity mismatch")
    if changes != [delta["transition_member_digest"] for delta in deltas]:
        raise ValueError("Transition identity mismatch")
    return dict(gold_rows=len(members), daily_sha256=daily, transition_sha256=changes)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", nargs="+", help="Ten-character run IDs from the local K3s replay")
    args = parser.parse_args()
    dedicated_cluster()
    for run in args.runs:
        if not re.fullmatch("[a-f0-9]{10}", run):
            raise ValueError("Invalid run ID")
        with minio(run) as config:
            print(json.dumps(dict(run_id=run, **audit(config))), flush=True)
