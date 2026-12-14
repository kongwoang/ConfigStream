"""Synthetic histories shared by streaming and analytics tests."""

import json
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path

import pytest

from schemas import ConfigSnapshot


@pytest.fixture
def ris_rows():
    return json.loads((Path(__file__).parent / "fixtures/ris.json").read_text())


def snapshot(asset, version, time, content):
    return ConfigSnapshot(
        snapshot_id=f"{asset}-v{version}",
        asset_id=asset,
        version=version,
        event_time=time,
        ingest_time=time,
        content=content,
        hash=sha256(content.encode()).hexdigest(),
    )


@pytest.fixture
def observed_fixture():
    def row(asset, version, day, content):
        return snapshot(asset, version, datetime(2024, 1, day, 3, tzinfo=UTC), content + "\n")

    return [
        row("server", 1, 1, "timeout 30"),
        row("logger", 1, 1, "logging enabled"),
        row("server", 2, 3, "timeout 60"),
        row("logger", 2, 3, "logging disabled"),
        row("replacement", 1, 4, "timeout 60"),
        row("logger", 3, 4, "logging enabled"),
        row("replacement", 2, 5, "timeout 90"),
    ]


@pytest.fixture
def terraform_fixture():
    def row(asset, version, year, content):
        return snapshot(asset, version, datetime(year, 1, 1, 2, tzinfo=UTC), content + "\n")

    def release(value):
        return 'resource "null_resource" "example" {\n  triggers = { release = "' + value + '" }\n}'

    return [
        row("app", 1, 2015, release("a")),
        row("east", 1, 2015, 'variable "region" { default = "test-east" }'),
        row("app", 2, 2017, release("b")),
        row("app", 3, 2017, release("a")),
        row("replacement", 1, 2022, release("a")),
        row("west", 1, 2022, 'variable "region" { default = "test-west" }'),
        row("other", 1, 2022, 'variable "example" { default = "safe-again" }'),
        row("replacement", 2, 2026, release("c")),
    ]
