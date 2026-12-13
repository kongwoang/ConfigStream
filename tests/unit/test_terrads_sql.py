import json
from hashlib import sha256
from pathlib import Path

import pytest

from infra.trino import check as trino_check

EVIDENCE = Path("workloads/results/milestone")


def test_airflow_receipt_and_trino_guard(tmp_path, monkeypatch):
    run = json.loads((EVIDENCE / "airflow-trino.json").read_text())
    spark = (EVIDENCE / "terrads-analytics.json").read_text()
    (tmp_path / "spark.json").write_text(spark)
    sql = Path("infra/trino/profiles.sql").read_bytes()
    assert run["sql_sha256"] == sha256(sql).hexdigest()
    assert run["dag"]["tasks"] == {"spark_profiles": "success", "trino_check": "success"}
    assert run["sources"] == json.loads(spark)["sources"]
    groups = [list(row.values()) for row in run["groups"]]
    totals = run["rows_unique_repos_assets"]

    def verify():
        responses = iter(zip(run["query_ids"], [[], [], groups, [totals]], strict=True))
        monkeypatch.setattr(trino_check, "query", lambda *_: next(responses))
        return trino_check.check(tmp_path, "fixture")

    assert verify()["result"] == "PASS"
    totals[1] -= 1
    with pytest.raises(RuntimeError, match="mismatch"):
        verify()
    totals[1] += 1
    groups[0][2] += 1
    with pytest.raises(RuntimeError, match="mismatch"):
        verify()
