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
