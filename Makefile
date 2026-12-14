SHELL := /bin/sh
PYTHON ?= python3
UV := .tools/uv/bin/uv
DOCKER ?= docker
PY := .venv/bin/python
export UV_CACHE_DIR := $(CURDIR)/.cache/uv
export UV_PYTHON_INSTALL_DIR := $(CURDIR)/.tools/python
export TMPDIR := $(CURDIR)/.cache/tmp

.DEFAULT_GOAL := help
.PHONY: help setup setup-full spark-setup lake-setup search-setup api-setup
.PHONY: check lint format test api-test spark-test clean

help:
	@printf '%s\n' \
	  'ConfigStream | IT4043E' \
	  '  make setup                Install the base Python environment' \
	  '  make setup-full           Install all Python extras for Spark and the API' \
	  '  make processing-demo      Normalize two snapshots and compute their diff' \
	  '  make demo-live            Start the prepared K3s VM, API tunnel and dashboard' \
	  '  make rpki-layers          Inspect MinIO layers while Trino runs' \
	  '  make rpki-show            Trace Airflow to Bronze, Silver, Gold and the mart' \
	  '  make rpki-demo            Replay 14 days on K3s and publish the Trino mart' \
	  '  make rpki-restart-kafka   Restart the idle demo broker and verify the replay' \
	  '  make rpki-restart-minio   Restart idle MinIO and verify archive hashes' \
	  '  make rpki-load            Send paced Kafka pulses to Spark Bronze on K3s' \
	  '  make rpki-scale           Repeat 800 msg/s bursts with RPKI_EXECUTORS=1 or 2' \
	  '  make rpki-cohort          Check daily ASN counts, buckets and cache locally' \
	  '  make rpki-plans           Compare joins, scans and partition counts locally' \
	  '  make rpki-restore         Recover RPKI archives from one surviving HDFS replica' \
	  '  make k8s-demo             Replay 3 x DEMO_COPIES deliveries and verify recovery' \
	  '  make lakehouse-setup      Prepare Airflow, Trino, Iceberg, DuckDB and dbt' \
	  '  make lakehouse-demo       Run Kafka to dashboard after make demo-live' \
	  '  make lakehouse-drill      Inject a bad pair in an isolated Iceberg table' \
	  '  make monitor              Start local Prometheus and Grafana' \
	  '  make airflow-ui           Open the local Airflow scheduler and UI' \
	  '  make airflow-demo         Run the separate TerraDS analysis' \
	  '  make check                Check formatting, lint and run unit tests' \
	  '  make api-test             Run API tests after make api-setup' \
	  '  make spark-test           Run Spark tests after make spark-setup' \
	  'See docs/milestone-demo.md for the walkthrough.'

bootstrap:
	mkdir -p .cache/tmp .tools
	test -x "$(UV)" || ($(PYTHON) -m venv .tools/uv && .tools/uv/bin/python -m pip install --no-cache-dir 'uv==0.12.21')

.PHONY: bootstrap
setup: bootstrap
	"$(UV)" sync --locked --extra kafka --extra ris --extra dns

setup-full: bootstrap
	"$(UV)" sync --locked --all-extras

spark-setup: bootstrap
	"$(UV)" sync --locked --extra kafka --extra ris --extra spark --extra lake

lake-setup: bootstrap
	"$(UV)" sync --locked --extra kafka --extra spark --extra lake

search-setup: bootstrap
	"$(UV)" sync --locked --extra kafka --extra spark --extra lake --extra search

api-setup: bootstrap
	"$(UV)" sync --locked --extra kafka --extra spark --extra lake --extra search --extra api

check: lint test

lint:
	.venv/bin/ruff check .
	.venv/bin/ruff format --check .

format:
	.venv/bin/ruff format .
	.venv/bin/ruff check --fix .

test:
	$(PY) -m pytest tests/unit

api-test:
	$(PY) -m pytest tests/api

spark-test:
	$(PY) -m pytest tests/spark

clean:
	rm -rf .pytest_cache .ruff_cache build dist htmlcov .coverage

include infra/make/demo.mk
include infra/make/services.mk

.PHONY: analytics-run analytics-inspect benchmark-smoke
analytics-run:
	CONFIGSTREAM_LAKE_ENABLED=true $(PY) -m analytics.main $(ANALYTICS_ARGS)

analytics-inspect:
	CONFIGSTREAM_LAKE_ENABLED=true $(PY) -m analytics.main --inspect $(ANALYTICS_ARGS)

benchmark-smoke:
	$(PY) -m benchmarks.main --benchmark-id smoke --assets 500 --versions-per-asset 20 $(BENCHMARK_ARGS)
