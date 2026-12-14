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

airflow-demo lakehouse-demo rpki-demo airflow-ui: export AIRFLOW_HOME := $(CURDIR)/.cache/airflow
airflow-demo lakehouse-demo rpki-demo airflow-ui: export AIRFLOW__CORE__DAGS_FOLDER := $(CURDIR)/infra/airflow/dags
airflow-demo lakehouse-demo rpki-demo airflow-ui: export AIRFLOW__CORE__LOAD_EXAMPLES := False
airflow-demo lakehouse-demo rpki-demo airflow-ui: export AIRFLOW__CORE__LOAD_DEFAULT_CONNECTIONS := False
airflow-demo:
	.tools/airflow/bin/airflow db migrate
	.tools/airflow/bin/airflow dags test terrads_history

terrads-analytics terrads-analytics-test:
	@$(PY) -m infra.graphframes.setup
	@PYTHONPATH=.cache/graphframes/python PYSPARK_SUBMIT_ARGS="--jars $$(echo .cache/graphframes/graphframes*-0.10.0.jar | tr ' ' ',') pyspark-shell" \
	  $(PY) -m $(if $(filter terrads-analytics-test,$@),pytest -q tests/graphframes,analytics.terrads)

trino-check:
	$(PY) -m infra.trino.check

.PHONY: lakehouse-setup lakehouse-demo
lakehouse-setup: airflow-setup
	test -x .tools/lakehouse/bin/python || "$(UV)" venv --python $(PY) .tools/lakehouse
	"$(UV)" pip install --python .tools/lakehouse/bin/python -r infra/lakehouse/requirements.txt

lakehouse-demo:
	@curl -fsS --max-time 10 http://127.0.0.1:13000/readyz || { echo 'Start make demo-live first'; exit 1; }
	.tools/airflow/bin/airflow db migrate
	.tools/airflow/bin/airflow dags test configstream --conf '{"copies":$(DEMO_COPIES)}'

.PHONY: lakehouse-drill monitor
lakehouse-drill:
	PYTHONPATH=infra/k8s/scripts:src .tools/lakehouse/bin/python -m infra.lakehouse.drill

monitor:
	bash infra/monitor/monitor.sh

.PHONY: airflow-ui
airflow-ui:
	PATH="$(CURDIR)/.tools/airflow/bin:$$PATH" PYTHONPATH="$(CURDIR)/infra/airflow" \
	AIRFLOW__CORE__TASK_RUNNER=local_runner.LocalTaskRunner AIRFLOW__WEBSERVER__WORKERS=1 \
	AIRFLOW__WEBSERVER__WEB_SERVER_HOST=127.0.0.1 AIRFLOW__WEBSERVER__WEB_SERVER_PORT=18080 \
	.tools/airflow/bin/airflow standalone

.PHONY: rpki-data rpki-demo rpki-show rpki-plans rpki-cohort rpki-load
RPKI_LIMIT ?= 500

rpki-data:
	$(PY) data/download.py

rpki-demo: rpki-data
	.tools/airflow/bin/airflow db migrate
	.tools/airflow/bin/airflow dags test rpki_history --conf '{"limit":$(RPKI_LIMIT)}'

.PHONY: rpki-layers
rpki-layers:
	@PYTHONPATH=infra/k8s/scripts:src $(PY) -m infra.airflow.show_rpki --live

rpki-show:
	@PYTHONPATH=infra/k8s/scripts:src $(PY) -m infra.airflow.show_rpki

.PHONY: rpki-restart-kafka rpki-restart-minio
rpki-restart-kafka rpki-restart-minio:
	@PYTHONPATH=infra/k8s/scripts:src $(PY) -m infra.k8s.scripts.rpki_restart $(@:rpki-restart-%=%)

rpki-load: rpki-data
	@PYTHONPATH=infra/k8s/scripts:src $(PY) -m infra.k8s.scripts.rpki_demo --load

.PHONY: rpki-scale
RPKI_EXECUTORS ?= 1
RPKI_CAP ?= 2000
rpki-scale: rpki-data
	@PYTHONPATH=infra/k8s/scripts:src $(PY) -m infra.k8s.scripts.rpki_demo --scale $(RPKI_EXECUTORS) --limit $(RPKI_CAP)

rpki-cohort: rpki-data
	$(PY) -m spark.competency.rpki_cohort

rpki-plans: rpki-data
	$(PY) -m spark.competency.rpki_plans

.PHONY: rpki-restore
rpki-restore:
	bash infra/lakehouse/replica.sh
