SHELL := /bin/sh
PYTHON ?= python3
UV := .tools/uv/bin/uv
DOCKER ?= docker
PY := .venv/bin/python
export UV_CACHE_DIR := $(CURDIR)/.cache/uv
export UV_PYTHON_INSTALL_DIR := $(CURDIR)/.tools/python
export TMPDIR := $(CURDIR)/.cache/tmp

.DEFAULT_GOAL := help
.PHONY: help bootstrap setup setup-full spark-setup lake-setup search-setup api-setup
.PHONY: check lint format test api-test spark-test clean

help:
	@printf '%s\n' \
	  'ConfigStream  |  make <target>' \
	  '  Quick start   setup  processing-demo  demo-ui' \
	  '  K3s setup     setup-full  lakehouse-setup  rpki-data' \
	  '  Live demo     demo-live  monitor  airflow-ui    (separate terminals)' \
	  '  RPKI          rpki-demo  rpki-layers  rpki-show' \
	  '  Load tests    rpki-load  rpki-scale  rpki-plans  rpki-cohort' \
	  '  Recovery      rpki-restart-kafka  rpki-restart-minio  rpki-restore' \
	  '  Router        k8s-demo  lakehouse-demo  lakehouse-drill' \
	  '  TerraDS       airflow-demo  terrads-analytics  trino-check' \
	  '  Tests         check  api-test  spark-test' \
	  'See README.md for setup and docs/milestone-demo.md for the walkthrough.'

bootstrap:
	mkdir -p .cache/tmp .tools
	test -x "$(UV)" || ($(PYTHON) -m venv .tools/uv && .tools/uv/bin/python -m pip install --no-cache-dir 'uv==0.12.21')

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
