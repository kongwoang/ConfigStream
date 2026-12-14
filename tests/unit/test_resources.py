from types import SimpleNamespace

import pytest

from spark.competency import resources


def test_resource_tree_accounting_is_bounded_to_run(tmp_path, monkeypatch):
    assert resources.tree_rss("1 0 10\n2 1 20\n3 2 30\n4 0 99", 1) == 60 * 1024
    assert resources.tree_rss("1 0 10\n2 1 20", 99) is None

    def removed_file():
        raise FileNotFoundError("owned transient deletion")

    gone = SimpleNamespace(is_file=lambda: True, stat=removed_file)
    assert resources.directory_bytes(SimpleNamespace(rglob=lambda pattern: [gone])) == 0
    cancelled = []
    sampler = resources.ResourceSampler(
        tmp_path,
        SimpleNamespace(sparkContext=SimpleNamespace(cancelAllJobs=lambda: cancelled.append(True))),
    )

    def denied(root):
        raise PermissionError("owned sampling failure")

    monkeypatch.setattr(resources, "directory_bytes", denied)
    monkeypatch.setattr(resources, "command", lambda arguments: None)
    sampler.sample()
    assert sampler.failure == "resource_sampling_failed" and cancelled == [True]
    with pytest.raises(RuntimeError, match="safety validation"):
        sampler.check()


@pytest.mark.parametrize("table", [None, "99 0 10"])
def test_missing_process_tree_sampling_fails_closed(tmp_path, monkeypatch, table):
    cancelled = []
    sampler = resources.ResourceSampler(
        tmp_path,
        SimpleNamespace(sparkContext=SimpleNamespace(cancelAllJobs=lambda: cancelled.append(True))),
    )
    monkeypatch.setattr(resources, "command", lambda arguments: table)
    sampler.sample()
    assert sampler.failure == "resource_sampling_failed" and cancelled == [True]
    with pytest.raises(RuntimeError, match="safety validation"):
        sampler.check()
