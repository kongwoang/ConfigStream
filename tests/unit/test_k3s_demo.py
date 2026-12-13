import io
import json
import zipfile
from pathlib import Path

import pytest

from messaging.config import KafkaConfig
from spark.common.config import SparkConfig

ROOT = Path(__file__).resolve().parents[2]


@pytest.fixture
def demo(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "infra/k8s/scripts"))
    import demo

    return demo


@pytest.mark.parametrize("copies", [100, 1000])
def test_recovery_requires_same_commit_and_new_ack(demo, copies):
    path = ROOT / f"workloads/results/milestone/recovery-{copies * 3}.json"
    stages = json.loads(path.read_text())["stages"]
    demo.verify(stages, copies)
    stages[-1]["commit"]["checkpoint_ack"] = False
    with pytest.raises(RuntimeError):
        demo.verify(stages, copies)
    stages[-1]["commit"]["checkpoint_ack"] = True
    stages[1]["manifest_sha256"] = "0" * 64
    with pytest.raises(RuntimeError):
        demo.verify(stages, copies)


def test_comparable_load_trials_use_distinct_inputs_and_identical_code(demo):
    folder = ROOT / "workloads/results/milestone"
    names = ("recovery-300", "recovery-3000", "recovery-3000-repeat")
    runs = [json.loads((folder / f"{name}.json").read_text()) for name in names]
    assert len({run["run_id"] for run in runs}) == len(runs)
    for run, copies in zip(runs, (100, 1000, 1000), strict=True):
        assert run["status"] == "verified"
        assert run["runtime"] == runs[0]["runtime"]
        assert run["source_sha256"] == runs[0]["source_sha256"]
        seed, fault, restart, batch = run["stages"]
        assert seed["topic"] == "config.snapshots.demo-" + run["run_id"]
        assert fault["driver_phase"] == "Failed"
        assert restart["driver_phase"] == batch["driver_phase"] == "Succeeded"
        demo.verify(run["stages"], copies)


def test_foreign_or_multiple_log_records_are_rejected(demo):
    line = 'CONFIGSTREAM {"stage":"after_commit"}\n'
    assert demo.stage_result(line, "after_commit") == {"stage": "after_commit"}
    for log in ("complete", line + line):
        with pytest.raises(RuntimeError):
            demo.stage_result(log, "after_commit")


def test_isolated_snapshot_topic_binds_offsets():
    topic = "config.snapshots.demo-abc"
    env = {"KAFKA_SNAPSHOTS_TOPIC": topic, "SPARK_STARTING_OFFSETS": json.dumps({topic: {"0": 0}})}
    assert KafkaConfig.from_env(env).snapshots_topic == SparkConfig.from_env(env).snapshots_topic
    with pytest.raises(ValueError):
        SparkConfig.from_env({**env, "KAFKA_SNAPSHOTS_TOPIC": "config.snapshots"})
    with pytest.raises(ValueError):
        KafkaConfig.from_env({"KAFKA_SNAPSHOTS_TOPIC": "config.alerts"})


@pytest.mark.parametrize("mode", ["seed", "fail-stream", "stream", "batch"])
def test_isolated_job_submits_the_bundled_code(monkeypatch, mode):
    from types import SimpleNamespace

    import yaml

    monkeypatch.syspath_prepend(str(ROOT / "infra/k8s/scripts"))
    from submit import job_resources

    args = SimpleNamespace(
        image="configstream-k8s:fixture",
        run_id="test",
        mode=mode,
        demo_code="cs-demo-test",
        environment="cs-demo-test-env",
        search_writer=False,
    )
    *templates, job = job_resources(args, 900)
    launcher = job["spec"]["template"]["spec"]["containers"][0]
    command = launcher["command"]
    assert job["spec"]["backoffLimit"] == 0
    assert job["metadata"]["labels"]["demo-run"] == "test"
    if mode == "seed":
        assert not templates
        assert command == ["python", "/demo/application.py", "seed"]
        return

    template = yaml.safe_load(templates[0]["data"]["template.yaml"])
    executor = template["spec"]["containers"][0]
    assert "command" not in executor
    assert executor["volumeMounts"] == launcher["volumeMounts"]
    assert command[1:5] == [
        "--master",
        "k8s://https://kubernetes.default.svc:443",
        "--deploy-mode",
        "cluster",
    ]
    assert command[-4:] == [
        "--py-files",
        "local:///demo/source.zip",
        "local:///demo/application.py",
        mode,
    ]


def test_k3s_bundle_preserves_python_imports(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / "infra/k8s/scripts"))
    from demo_cluster import source_bundle

    files = source_bundle()
    with zipfile.ZipFile(io.BytesIO(files["source.zip"])) as bundle:
        for path in ("spark/streaming/main.py", "processing/diff.py", "lake/client.py"):
            assert bundle.read(path) == (ROOT / "src" / path).read_bytes()
        assert "analytics/terrads.py" not in bundle.namelist()
        assert all(
            name.endswith(".py") and not name.startswith("src/") for name in bundle.namelist()
        )
