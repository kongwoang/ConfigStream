# Local examples and dashboard
.PHONY: up status down
up status down:
	@$(PY) -m infra.demo $@

.PHONY: generator processing-demo kafka-stateful-demo demo-ui demo-live monitor spark-competency
generator:
	@$(PY) -m generator.main --assets 5 --events 10 --seed 42 --no-sleep

processing-demo:
	@$(PY) -m processing.demo

SPARK_COMPETENCY_OUTPUT ?= .cache/spark-competency

spark-competency:
	rm -rf "$(SPARK_COMPETENCY_OUTPUT)"
	@$(PY) -m spark.competency.run --output "$(abspath $(SPARK_COMPETENCY_OUTPUT))"
	@printf 'Spark competency receipt: %s/receipt.json\n' "$(SPARK_COMPETENCY_OUTPUT)"

kafka-stateful-demo:
	$(PY) -m generator.stateful $(PHASE6_ARGS)

demo-ui:
	cd frontend && npm run build && node tests/serve.mjs

demo-live:
	cd frontend && npm run build
	bash infra/k8s/scripts/demo-live.sh

monitor:
	bash infra/monitor/monitor.sh

# Airflow and SQL
.PHONY: airflow-setup lakehouse-setup airflow-ui
AIRFLOW := .tools/airflow/bin/airflow
DAGS := airflow-demo lakehouse-demo rpki-demo airflow-ui
$(DAGS): export AIRFLOW_HOME := $(CURDIR)/.cache/airflow
$(DAGS): export AIRFLOW__CORE__DAGS_FOLDER := $(CURDIR)/infra/airflow/dags
$(DAGS): export AIRFLOW__CORE__LOAD_EXAMPLES := False
$(DAGS): export AIRFLOW__CORE__LOAD_DEFAULT_CONNECTIONS := False

airflow-setup:
	bash infra/airflow/setup.sh

lakehouse-setup: airflow-setup
	test -x .tools/lakehouse/bin/python || "$(UV)" venv --python $(PY) .tools/lakehouse
	"$(UV)" pip install --python .tools/lakehouse/bin/python -r infra/lakehouse/requirements.txt

airflow-ui:
	PATH="$(CURDIR)/.tools/airflow/bin:$$PATH" PYTHONPATH="$(CURDIR)/infra/airflow" \
	AIRFLOW__CORE__TASK_RUNNER=local_runner.LocalTaskRunner AIRFLOW__WEBSERVER__WORKERS=1 \
	AIRFLOW__WEBSERVER__WEB_SERVER_HOST=127.0.0.1 AIRFLOW__WEBSERVER__WEB_SERVER_PORT=18080 \
	$(AIRFLOW) standalone

# Main pipeline and recovery drills
.PHONY: rpki-data rpki-demo rpki-layers rpki-show rpki-restart-kafka rpki-restart-minio rpki-restore
RPKI_LIMIT ?= 500
RPKI_LOSE_EXECUTOR ?= false

rpki-data:
	$(PY) data/download.py

rpki-demo: rpki-data
	$(AIRFLOW) db migrate
	$(AIRFLOW) dags test rpki_history --conf '{"limit":$(RPKI_LIMIT),"lose_executor":$(RPKI_LOSE_EXECUTOR)}'

rpki-layers:
	@$(PY) -m infra.airflow.show_rpki --live

rpki-show:
	@$(PY) -m infra.airflow.show_rpki

rpki-restart-kafka rpki-restart-minio:
	@$(PY) -m infra.k8s.scripts.rpki_restart $(@:rpki-restart-%=%)

rpki-restore:
	bash infra/lakehouse/replica.sh

# Load and query plan experiments
.PHONY: rpki-load rpki-scale rpki-plans rpki-cohort
RPKI_EXECUTORS ?= 1
RPKI_CAP ?= 2000

rpki-load: rpki-data
	@$(PY) -m infra.k8s.scripts.rpki_demo --load

rpki-scale: rpki-data
	@$(PY) -m infra.k8s.scripts.rpki_demo --scale $(RPKI_EXECUTORS) --limit $(RPKI_CAP)

rpki-cohort: rpki-data
	$(PY) -m spark.competency.rpki_cohort

rpki-plans: rpki-data
	$(PY) -m spark.competency.rpki_plans

# Router recovery and TerraDS analytics
.PHONY: k8s-demo lakehouse-demo lakehouse-drill airflow-demo terrads-analytics terrads-analytics-test trino-check
DEMO_COPIES ?= 100

k8s-demo:
	$(PY) -m infra.k8s.scripts.router_demo --copies "$(DEMO_COPIES)" --pause-search

lakehouse-demo:
	@curl -fsS --max-time 10 http://127.0.0.1:13000/readyz || { echo 'Start make demo-live first'; exit 1; }
	$(AIRFLOW) db migrate
	$(AIRFLOW) dags test configstream --conf '{"copies":$(DEMO_COPIES)}'

lakehouse-drill:
	PYTHONPATH=src .tools/lakehouse/bin/python -m infra.lakehouse.drill

airflow-demo:
	$(AIRFLOW) db migrate
	$(AIRFLOW) dags test terrads_history

terrads-analytics terrads-analytics-test:
	@$(PY) -m infra.graphframes.setup
	@PYTHONPATH=.cache/graphframes/python PYSPARK_SUBMIT_ARGS="--jars $$(echo .cache/graphframes/graphframes*-0.10.0.jar | tr ' ' ',') pyspark-shell" \
	  $(PY) -m $(if $(filter terrads-analytics-test,$@),pytest -q tests/graphframes,analytics.terrads)

trino-check:
	$(PY) -m infra.trino.check
