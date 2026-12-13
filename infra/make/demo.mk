# Small examples, dashboard and isolated K3s replay.
.PHONY: generator processing-demo kafka-stateful-demo demo-ui demo-live k8s-demo
DEMO_COPIES ?= 100

generator:
	@$(PY) -m generator.main --assets 5 --events 10 --seed 42 --no-sleep

processing-demo:
	@$(PY) -m processing.demo

kafka-stateful-demo:
	$(PY) -m scripts.kafka_stateful_demo $(PHASE6_ARGS)

demo-ui:
	cd frontend && npm run build && node tests/serve.mjs

demo-live:
	cd frontend && npm run build
	bash infra/k8s/scripts/demo-live.sh

k8s-demo:
	$(PY) infra/k8s/scripts/demo.py --copies "$(DEMO_COPIES)" --pause-search

# Run the local analytical branch separately from the K3s stream.
.PHONY: airflow-setup airflow-demo terrads-analytics terrads-analytics-test trino-check
airflow-setup:
	bash infra/airflow/setup.sh

airflow-demo: export AIRFLOW_HOME := $(CURDIR)/.cache/airflow
airflow-demo: export AIRFLOW__CORE__DAGS_FOLDER := $(CURDIR)/infra/airflow/dags
airflow-demo: export AIRFLOW__CORE__LOAD_EXAMPLES := False
airflow-demo: export AIRFLOW__CORE__LOAD_DEFAULT_CONNECTIONS := False
airflow-demo:
	.tools/airflow/bin/airflow db migrate
	.tools/airflow/bin/airflow dags test terrads_history

terrads-analytics terrads-analytics-test:
	@$(PY) -m infra.graphframes.setup
	@PYTHONPATH=.cache/graphframes/python PYSPARK_SUBMIT_ARGS="--jars $$(echo .cache/graphframes/graphframes*-0.10.0.jar | tr ' ' ',') pyspark-shell" \
	  $(PY) -m $(if $(filter terrads-analytics-test,$@),pytest -q tests/graphframes,analytics.terrads)

trino-check:
	$(PY) -m infra.trino.check
