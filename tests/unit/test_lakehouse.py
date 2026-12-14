"""Small contracts for the live, recorded and failed presentation paths."""

import json
from pathlib import Path

import pytest

from infra.lakehouse import pipeline

ROOT = Path(__file__).resolve().parents[2]


def test_saved_walkthrough_links_one_run_to_all_five_tasks():
    run = json.loads((ROOT / "frontend/public/research/lakehouse.json").read_text())
    pipeline.verify(run["stages"], 1000)
    assert run["dag"]["state"] == "success"
    assert len(run["dag"]["tasks"]) == 5 and set(run["dag"]["tasks"].values()) == {"success"}
    topic = "config.snapshots.demo-" + run["run_id"]
    assert run["iceberg"]["offset_check"] == [3000, 3000, 0, 2999, topic, topic]
    assert run["iceberg"]["history"]["files"] == [2, 1]
    assert run["iceberg"]["history"]["first_versions"] == [1]
    asset = run["stages"][-1]["asset_id"]
    assert run["quality"]["summary"] == [asset, 2, 2, 1, 1]
    assert run["quality"]["tests_passed"] == 9
    assert asset == run["published_asset"] == f"demo-{run['run_id']}-router"


def test_failed_stage_is_visible_without_internal_rows(tmp_path):
    directory = tmp_path / "demo"
    directory.mkdir()
    private = dict(metadata="private paths", history={"files": [2, 1]})
    quality = dict(asset_id="asset", query_id="query", tests_passed=9, snapshots=["private"])
    run = dict(status="index", iceberg=private, quality=quality)
    pipeline.publish(directory, run, "failed")
    display = (tmp_path / "demo-run.json").read_text()
    assert json.loads(display)["failed_at"] == "index"
    assert "private" not in display
    assert json.loads((directory / "run.json").read_text())["quality"] == quality


def test_recorded_pressure_stop_matches_the_first_three_consecutive_breaches():
    guard = json.loads((ROOT / "frontend/public/research/guard.json").read_text())
    rates = guard["swapout_mib_s"]
    assert len(guard["elapsed_s"]) == len(rates)
    assert guard["threshold_mib_s"] == 16
    assert guard["deliveries"] == 3000 and guard["failed_at"] == "stream"
    assert [i for i, rate in enumerate(rates) if rate > 16] == list(
        range(len(rates) - 3, len(rates))
    )
    retry = guard["retry"]
    assert retry["max_consecutive_breaches"] < 3
    assert retry["deliveries"] == retry["offsets"] == guard["deliveries"]
    assert retry["checkpoint_ack"] == [False, True]
    assert len(retry["tasks"]) == 5 and set(retry["tasks"].values()) == {"success"}


def test_block_invalid_pairs_and_unrelated_assets_before_publication():
    key = "demo-1234567890"
    asset = key + "-router"
    snapshots = [
        dict(asset_id=asset, snapshot_id=f"{key}-v{version}", version=version) for version in [1, 2]
    ]
    diff = dict(asset_id=asset, old_snapshot_id=key + "-v1", new_snapshot_id=key + "-v2", changed=1)
    data = dict(
        snapshots=snapshots,
        diffs=[diff],
        asset_id=asset,
        summary=[asset, 2, 2, 1, 1],
        tests_passed=9,
    )
    run = {"run_id": "1234567890", "quality": data}
    assert pipeline.verified_rows(run) == data
    for field, value in (("new_snapshot_id", key + "-v1"), ("asset_id", "other")):
        data["diffs"] = [{**diff, field: value}]
        with pytest.raises(ValueError, match="publication"):
            pipeline.verified_rows(run)
    data.update(diffs=[diff], tests_passed=8)
    with pytest.raises(ValueError, match="publication"):
        pipeline.verified_rows(run)


def test_recorded_rpki_mart_agrees_with_source_days_and_batch_limits():
    evidence = ROOT / "workloads/results/milestone"
    days = json.loads((evidence / "rpki-oracle.json").read_text())
    recorded = json.loads((ROOT / "frontend/public/research/rpki-mart.json").read_text())
    report = json.loads((evidence / "rpki-k3s.json").read_text())
    assert recorded["run_id"] == report["run"]
    assert recorded["airflow_run"] == report["airflow"]["id"]
    assert recorded["query_id"] == report["mart"]["query_id"]
    assert recorded["daily"] == report["mart"]["daily"] == days and len(days) == 14
    assert recorded["messages"] == report["spark"]["offsets"]
    assert recorded["silver"] == report["spark"]["silver"]
    assert recorded["gold"] == report["spark"]["gold"]
    assert days[0]["added"] is None and days[0]["removed"] is None
    for old, new in zip(days[:-1], days[1:], strict=True):
        assert old["active"] + new["added"] - new["removed"] == new["active"]
    counts = json.loads((evidence / "rpki-plans.json").read_text())["daily_rows"]
    assert [d["active"] for d in days] == counts
    runs = json.loads((evidence / "rpki-cluster.json").read_text())["runs"]
    assert [r["limit"] for r in runs] == [500, 1000, 2000]
    for run in runs:
        pending = run["producer"]["messages"]
        for batch in run["batches"]:
            assert 0 < batch["messages"] <= run["limit"]
            pending -= batch["messages"]
            assert pending == batch["pending"]
        assert pending == 0
        assert sum(b["ms"] for b in run["batches"]) == run["trigger_ms"]
        assert run["silver"] == sum(counts) and run["gold"] == recorded["gold"]
        assert run["rollback_rows"] == [14, 15, 14]
