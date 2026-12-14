import json
import sqlite3
from unittest.mock import Mock

import pytest

from infra import demo


@pytest.mark.parametrize("state", ["queued", "running"])
def test_busy_dag_keeps_demo_running(monkeypatch, tmp_path, state):
    db = tmp_path / ".cache/airflow/airflow.db"
    db.parent.mkdir(parents=True)
    with sqlite3.connect(db) as connection:
        connection.execute("CREATE TABLE dag_run (dag_id TEXT, state TEXT)")
        connection.execute("INSERT INTO dag_run VALUES ('rpki_history', ?)", (state,))
    monkeypatch.setattr(demo, "ROOT", tmp_path)
    monkeypatch.setattr(demo, "owned", lambda: [("demo-live", 1234)])
    signal = Mock()
    monkeypatch.setattr(demo.os, "killpg", signal)
    with pytest.raises(SystemExit, match="rpki_history is active"):
        demo.stop()
    signal.assert_not_called()


def test_ignore_reused_process_id(monkeypatch, tmp_path):
    (tmp_path / "monitor.pid").write_text(json.dumps([1234, "old"]))
    monkeypatch.setattr(demo, "CACHE", tmp_path)
    monkeypatch.setattr(demo, "identity", lambda pid: "new")
    assert not dict(demo.owned())


def test_second_start_only_opens_dashboard(monkeypatch):
    monkeypatch.setattr(demo, "owned", lambda: [(name, 1234) for name in demo.SERVICES])
    monkeypatch.setattr(demo, "pending", lambda: "")
    monkeypatch.setattr(demo, "status", lambda: None)
    launch, browser = Mock(), Mock()
    monkeypatch.setattr(demo.subprocess, "Popen", launch)
    monkeypatch.setattr(demo.subprocess, "run", browser)
    demo.start()
    launch.assert_not_called()
    browser.assert_called_once_with(["open", demo.DASHBOARD], check=True)
