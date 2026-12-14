import sqlite3
from contextlib import closing

import pytest

from infra.k8s.scripts import rpki_demo as demo
from infra.k8s.scripts import rpki_restart as drill
from infra.k8s.scripts.submit import spark_config


def test_executor_drill_only_interrupts_the_first_attempt_once(monkeypatch, tmp_path):
    pod = {"metadata": {"name": "executor-1", "uid": "first"}, "status": {"phase": "Running"}}
    calls = []
    log = "RPKI_BRONZE_ATTEMPT 1"

    def get(*args):
        assert (
            args[-1]
            == "configstream-owned=phase20k,demo-run=abc,demo-stage=stream,spark-role=executor"
        )
        return {"items": [pod]}

    def command(*args, **kwargs):
        if args[0] == "logs":
            return log
        calls.append(args)

    monkeypatch.setattr(demo, "get", get)
    monkeypatch.setattr(demo, "kubectl", command)
    demo.interrupt_executor("abc", tmp_path)
    assert not calls
    log = "RPKI_BRONZE_ATTEMPT 0"
    demo.interrupt_executor("abc", tmp_path)
    demo.interrupt_executor("abc", tmp_path)
    assert calls == [
        ("delete", "-n", "cs-processing", "pod", "executor-1", "--grace-period=1", "--wait=false")
    ]


def test_restart_refuses_concurrent_jobs(monkeypatch, tmp_path):
    db = tmp_path / "airflow.db"
    with closing(sqlite3.connect(db)) as conn:
        conn.executescript("CREATE TABLE dag_run(state); INSERT INTO dag_run VALUES ('queued');")
        with pytest.raises(RuntimeError, match="Airflow"):
            drill.ensure_idle(db)
        conn.execute("UPDATE dag_run SET state='success'")
        conn.commit()
    pod = {"status": {"phase": "Running"}}
    monkeypatch.setattr(drill, "get", lambda *args: {"items": [pod]})
    with pytest.raises(RuntimeError, match="processing"):
        drill.ensure_idle(db)
    pod["status"]["phase"] = "Succeeded"
    drill.ensure_idle(db)


def test_trino_pod_is_removed_if_verification_fails(tmp_path, monkeypatch):
    from infra.trino import cluster

    calls = []

    def command(*args, **kwargs):
        calls.append(args)
        return "pod/rpki-trino-123"

    monkeypatch.setattr(cluster, "kubectl", command)
    monkeypatch.setattr(cluster, "get", lambda *args: {"status": {}})
    monkeypatch.setattr(cluster, "tunnel", lambda *args: pytest.fail("missing endpoint"))
    with pytest.raises(pytest.fail.Exception, match="missing endpoint"):
        cluster.run(tmp_path, None)
    assert calls[-1] == (
        "delete",
        "-n",
        "cs-processing",
        "pod/rpki-trino-123",
        "--ignore-not-found",
    )


def test_only_scale_trials_use_the_smaller_pod_budget():
    normal = spark_config("abc123def0", "stream")
    assert normal["spark.executor.memoryOverhead"] == "512m"
    assert "spark.kubernetes.driverEnv.RPKI_SCALE" not in normal
    for count in (1, 2):
        conf = spark_config("abc123def0", "stream", scale=count)
        assert conf["spark.executor.instances"] == str(count)
        assert conf["spark.kubernetes.driverEnv.RPKI_SCALE"] == str(count)
        assert conf["spark.executor.cores"] == "1"
        assert conf["spark.driver.memoryOverhead"] == "320m"
        assert conf["spark.executor.memoryOverhead"] == "256m"


def test_minio_startup_retry_is_bounded_and_only_for_connection_errors(monkeypatch):
    from unittest.mock import Mock, call

    error = pytest.importorskip("botocore.exceptions").EndpointConnectionError(endpoint_url="test")
    from infra.k8s.application import wait_for_lake

    sleep = Mock()
    check = Mock(side_effect=[error, None])
    monkeypatch.setattr("time.sleep", sleep)
    monkeypatch.setattr("lake.client.ensure_bucket", check)
    wait_for_lake("demo")
    assert check.call_count == 2
    sleep.assert_called_once_with(2)
    sleep.reset_mock()
    check.side_effect = error
    with pytest.raises(type(error)):
        wait_for_lake("demo")
    assert sleep.call_args_list == [call(2), call(4), call(8)]
    check.side_effect = PermissionError
    with pytest.raises(PermissionError):
        wait_for_lake("demo")
    assert check.call_count == 7


def test_replay_reconciles_the_seed_before_publication(monkeypatch, tmp_path):
    calls = []
    offsets = 4

    def submit(run_id, directory, mode, stage, **kwargs):
        calls.append((mode, stage))
        if mode == "seed":
            return {"messages": 4, "rows": 3, "retries": 0}
        return {"offsets": offsets, "silver": 3, "gold": 2}

    progress = []
    monkeypatch.setattr(demo, "submit", submit)
    monkeypatch.setattr(demo, "backlog", lambda directory, pending: progress.append(pending))
    demo.replay("abc123def0", tmp_path, drill=False)
    assert calls == [("seed", "kafka"), ("stream", "rpki")]
    assert progress == [4, 0]
    offsets = 3
    with pytest.raises(ValueError, match="lost records"):
        demo.replay("abc123def0", tmp_path, drill=False)
    assert progress[-2:] == [4, None]


def test_airflow_progress_uses_current_run_and_actual_driver_counts(monkeypatch, tmp_path):
    import json

    directory = tmp_path / "demo-0123456789"
    directory.mkdir()
    output = tmp_path / "rpki-live.json"
    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", "first")
    demo.progress(directory, "bronze", messages=5085, read=0)
    driver = dict(metadata=dict(name="driver"), status=dict(phase="Running"))
    monkeypatch.setattr(demo, "get", lambda *args: {"items": [driver]})
    monkeypatch.setattr(demo, "backlog", lambda folder, n: None)
    log = "RPKI_READ 1000\nRPKI_READ 2000\n"
    monkeypatch.setattr(demo, "kubectl", lambda *args, **kwargs: log)
    demo.observe(directory, "0123456789", 5085, False)
    assert json.loads(output.read_text())["read"] == 2000
    log += "RPKI_READ 5085\n"
    demo.observe(directory, "0123456789", 5085, False)
    assert json.loads(output.read_text())["stage"] == "silver"
    log += "RPKI_SILVER 5062923\n"
    demo.observe(directory, "0123456789", 5085, False)
    saved = json.loads(output.read_text())
    assert saved["stage"] == "gold" and saved["silver"] == 5062923
    assert saved["messages"] == saved["read"] == 5085
    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", "second")
    demo.progress(directory, "source")
    new = json.loads(output.read_text())
    assert new["airflow_run"] == "second" and "silver" not in new and "read" not in new
