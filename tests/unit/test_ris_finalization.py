import pytest

from analytics.ris import COLUMNS, reconcile_sorted


def tagged(rows, origin):
    return [(*(row[name] for name in COLUMNS), origin) for row in rows]


def compare(actual, expected):
    return list(
        reconcile_sorted(sorted(tagged(actual, 0) + tagged(expected, 1), key=lambda row: row[0]))
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("attribute_digest", "f" * 64),
        ("peer_asn", 64515),
        ("peer_ip", "192.0.2.254"),
        ("action", "withdrawal"),
        ("prefix", "198.51.100.0/24"),
        ("source_seconds", 2),
        ("artifact_sha256", "b" * 64),
        ("provenance_manifest_id", "c" * 64),
        ("path_id", 123),
        ("source_microseconds", 123),
        ("timestamp_precision", "microsecond"),
        ("byte_offset", 111),
        ("all_record_index", 12),
        ("expansion_ordinal", 7),
        ("afi", 2),
        ("safi", 2),
        ("content_fingerprint", "f" * 64),
    ],
)
def test_streaming_conflict_full_projection(ris_rows, field, value):
    rows = ris_rows
    changed = {**rows[0], field: value}
    assert rows[0][field] != value
    output = compare([*rows, changed], rows)
    conflicts = [row[0] for row in output if row[-1] == "conflict"]
    assert conflicts == [rows[0]["logical_record_id"]]


def test_streaming_missing_extra_multiplicity_and_retries(ris_rows):
    rows = ris_rows
    extra = {**rows[0], "logical_record_id": "f" * 64}
    output = compare([*rows[:-1], *rows[:-1], extra], rows)
    assert {row[0] for row in output if row[-1] == "missing"} == {rows[-1]["logical_record_id"]}
    assert {row[0] for row in output if row[-1] == "unexpected"} == {"f" * 64}
    assert len([row for row in output if row[-1] == "accepted"]) == 3
    full = compare(rows * 10, rows)
    assert len(full) == 4
    fingerprint_index = COLUMNS.index("content_fingerprint")
    assert len({row[fingerprint_index] for row in full}) == 2


def test_streaming_group_is_not_buffered_and_order_fails_closed(ris_rows):
    rows = ris_rows
    row = tuple(rows[0][name] for name in COLUMNS)

    def duplicate_stream():
        for _ in range(100000):
            yield (*row, 0)
        yield (*row, 1)

    assert list(reconcile_sorted(duplicate_stream())) == [(*row, "accepted")]
    with pytest.raises(ValueError, match="sorted"):
        list(reconcile_sorted(sorted(tagged(rows, 0), reverse=True)))
