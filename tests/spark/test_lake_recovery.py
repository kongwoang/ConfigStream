import json

import pytest

from lake.config import LakeConfig
from spark.common.config import SparkConfig
from spark.common.runtime import create_session


@pytest.mark.parametrize("failure", ["before_output", "before_manifest"])
def test_retry_only_publishes_after_manifest_commit(tmp_path, monkeypatch, failure):
    from generator.stateful import demo_history
    from spark.streaming.sinks import lake as sink
    from spark.streaming.stateful import OUTPUT_SCHEMA

    config = SparkConfig(
        master="local[2]",
        runtime_dir=tmp_path / "runtime",
        checkpoint_dir=tmp_path / "checkpoint",
        lake=LakeConfig("owned", "owned"),
    )
    config.checkpoint_dir.mkdir()
    query = "00000000-0000-4000-8000-000000000016"
    (config.checkpoint_dir / "metadata").write_text(json.dumps({"id": query}))
    monkeypatch.setattr(LakeConfig, "uri", lambda self, suffix: str(tmp_path / "lake" / suffix))
    commits = {}
    monkeypatch.setattr(sink, "load_commit", lambda lake, query, batch: commits.get((query, batch)))

    def save(lake, item):
        commits[(item["query_id"], item["batch_id"])] = item

    monkeypatch.setattr(sink, "save_commit", save)
    snapshot = demo_history("owned")[0]
    payload = json.dumps(
        {
            "normalization_version": "text-v1",
            "snapshot_id": snapshot.snapshot_id,
            "asset_id": snapshot.asset_id,
            "version": 1,
            "event_time": snapshot.event_time.isoformat(),
            "ingest_time": snapshot.ingest_time.isoformat(),
            "raw_hash": snapshot.hash,
            "normalized_hash": snapshot.hash,
            "normalized_content": "owned fixture",
        }
    )
    session = create_session(
        SparkConfig(master="local[2]", runtime_dir=config.runtime_dir), kafka=False
    )
    try:
        batch = session.createDataFrame(
            [("normalized_snapshot", snapshot.asset_id, snapshot.event_time, "{}", payload)],
            OUTPUT_SCHEMA,
        )
        original_frame = sink.dataset_frame

        def fail(*args):
            raise RuntimeError("owned sink failure")

        if failure == "before_output":
            monkeypatch.setattr(sink, "dataset_frame", fail)
        else:
            monkeypatch.setattr(sink, "save_commit", fail)
        with pytest.raises(RuntimeError, match="sink failure"):
            sink.write_lake_batch(batch, 0, config, {"normalized_snapshot": 1})
        assert not commits
        assert (
            sink.read_committed(session, config.lake, "processed/snapshots", manifests=[]).count()
            == 0
        )
        monkeypatch.setattr(sink, "dataset_frame", original_frame)
        monkeypatch.setattr(sink, "save_commit", save)
        sink.write_lake_batch(batch, 0, config, {"normalized_snapshot": 1})
        published = commits[(query, 0)]
        assert published["format_version"] == "2.0"
        assert published["files"]["processed/snapshots"]
        before = {path: path.read_bytes() for path in (tmp_path / "lake").rglob("*.parquet")}
        sink.write_lake_batch(batch, 0, config, {"normalized_snapshot": 1})
        assert before == {
            path: path.read_bytes() for path in (tmp_path / "lake").rglob("*.parquet")
        }
        restored = sink.read_committed(
            session, config.lake, "processed/snapshots", manifests=[published]
        ).first()
        assert (
            restored.snapshot_id == snapshot.snapshot_id
            and restored.normalization_version == "text-v1"
        )
    finally:
        session.stop()
