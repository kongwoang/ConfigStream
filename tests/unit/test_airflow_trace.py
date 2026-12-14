import json
import sqlite3
from contextlib import closing

import pytest

from infra.airflow.show_rpki import selected_run


def test_only_successful_rpki_runs_with_a_valid_xcom_can_select_files(tmp_path):
    db = tmp_path / "airflow.db"
    with closing(sqlite3.connect(db)) as conn:
        conn.executescript("""
            CREATE TABLE dag_run(dag_id, run_id, state, end_date);
            CREATE TABLE xcom(dag_id, run_id, task_id, key, value);
        """)
        for i, state in enumerate(["success", "success", "failed", "running"]):
            conn.execute("INSERT INTO dag_run VALUES ('rpki_history', ?, ?, ?)", (str(i), state, i))
            conn.execute(
                "INSERT INTO xcom VALUES ('rpki_history', ?, 'kafka_spark_k3s', 'return_value', ?)",
                (str(i), json.dumps(f"{i:010x}")),
            )
        conn.commit()
        assert selected_run(db) == ("1", "0000000001")
        assert selected_run(db, live=True) == ("3", "0000000003")
        with pytest.raises(ValueError, match="No successful"):
            selected_run(db, "3")
        with pytest.raises(ValueError, match="Wait for"):
            selected_run(db, "1", live=True)
        assert selected_run(db, "0") == ("0", "0000000000")
        with pytest.raises(ValueError, match="No successful"):
            selected_run(db, "2")
        conn.execute("UPDATE xcom SET value=?", (json.dumps("../invalid"),))
        conn.commit()
        with pytest.raises(ValueError, match="Unexpected"):
            selected_run(db)
