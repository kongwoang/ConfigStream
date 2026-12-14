from analytics.dns import compare_groups
from spark.common.config import SparkConfig
from spark.common.runtime import create_session


def test_compare_only_shared_groups_and_report_unknown_vantage(tmp_path):
    config = SparkConfig(runtime_dir=tmp_path, master="local[2]")
    session = create_session(config, kafka=False)
    columns = ["group_key", "group_id", "addresses_json", "workers_json"]
    try:
        stable = ("stable", "s", '["192.0.2.4"]', '["w1"]')
        previous = session.createDataFrame(
            [
                stable,
                ("changed", "a", '["192.0.2.1","192.0.2.2"]', '["w1"]'),
                ("old", "o", '["192.0.2.5"]', '["w1"]'),
            ],
            columns,
        )
        current = session.createDataFrame(
            [
                stable,
                ("changed", "b", '["192.0.2.2","192.0.2.3"]', '["w2"]'),
                ("new", "n", '["192.0.2.6"]', '["w1"]'),
            ],
            columns,
        )
        differences, summary = compare_groups(previous, current)
        changed = differences.where("group_key = 'changed'").first()
        assert changed.added_values == ["192.0.2.3"]
        assert changed.removed_values == ["192.0.2.1"]
        assert changed.unchanged_values == ["192.0.2.2"]
        assert changed.strict_qualification == "vantage_unverified"
        assert summary["common_groups"] == summary["strict_unknown_qualification_groups"] == 2
        assert summary["changed_groups"] == summary["same_recorded_worker_sets"] == 1
        assert summary["new_observed_groups"] == summary["no_longer_observed_groups"] == 1
        assert summary["strict_matched_vantage_eligible"] == 0
        assert summary["causal_interpretation"] == "unknown"
    finally:
        session.stop()
