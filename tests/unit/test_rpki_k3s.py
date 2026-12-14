import sqlite3
from contextlib import closing
from pathlib import Path

import pytest


@pytest.fixture
def scripts(monkeypatch):
    monkeypatch.syspath_prepend(str(Path("infra/k8s/scripts").resolve()))
    import rpki_demo
    import rpki_restart

    return rpki_demo, rpki_restart


def test_executor_drill_only_interrupts_the_first_attempt_once(scripts, monkeypatch, tmp_path):
    demo, _ = scripts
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


def test_restart_refuses_concurrent_jobs(scripts, monkeypatch, tmp_path):
    _, drill = scripts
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


def test_trino_pod_is_removed_if_verification_fails(scripts, tmp_path, monkeypatch):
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


def test_only_scale_trials_use_the_smaller_pod_budget(scripts):
    from types import SimpleNamespace

    from submit import spark_config

    args = SimpleNamespace(image="fixture", run_id="test", mode="stream", demo_code="cs-demo-test")
    normal = spark_config(args)
    assert normal["spark.executor.memoryOverhead"] == "512m"
    assert "spark.kubernetes.driverEnv.RPKI_SCALE" not in normal
    for count in (1, 2):
        args.scale = count
        conf = spark_config(args)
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
