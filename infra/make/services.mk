# Local services and their integration tests.
COMPOSE := $(DOCKER) compose -f infra/docker/compose.yaml
KAFKA_CONSUME_MAX_MESSAGES ?= 1
.PHONY: kafka-up kafka-down kafka-topics kafka-status kafka-demo integration-test
.PHONY: kafka-consume-assets kafka-consume-events kafka-consume-snapshots kafka-consume-alerts

kafka-up:
	$(COMPOSE) up -d --wait --wait-timeout 180 kafka

kafka-down:
	$(COMPOSE) down

kafka-topics:
	$(PY) -m messaging.topics

kafka-status:
	$(COMPOSE) ps

kafka-demo:
	$(PY) -m generator.main --assets 3 --events 8 --rate 100 --seed 42 --no-sleep --sink kafka

kafka-consume-assets kafka-consume-events kafka-consume-snapshots kafka-consume-alerts:
	$(COMPOSE) exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
		--bootstrap-server kafka:29092 --topic config.$(patsubst kafka-consume-%,%,$@) \
		--from-beginning --timeout-ms 10000 --max-messages $(KAFKA_CONSUME_MAX_MESSAGES) \
		--property print.key=true

integration-test:
	$(PY) -m pytest -m integration tests/integration

.PHONY: spark-stream spark-integration-test
spark-stream:
	$(PY) -m spark.streaming.main $(SPARK_ARGS)

spark-integration-test:
	$(PY) -m pytest -m spark_integration tests/spark_integration

.PHONY: lake-env lake-up lake-down lake-init lake-stream lake-inspect lake-integration-test
lake-env:
	$(PY) -m lake.dev_credentials

lake-up:
	$(PY) -m lake.main --check-config
	$(COMPOSE) --profile lake up -d --build --wait --wait-timeout 180

lake-down:
	$(COMPOSE) --profile lake down

lake-init:
	$(PY) -m lake.main

lake-stream:
	CONFIGSTREAM_LAKE_ENABLED=true $(PY) -m spark.streaming.main $(SPARK_ARGS)

lake-inspect:
	$(PY) -m lake.inspect $(LAKE_ARGS)

lake-integration-test:
	$(PY) -m pytest -m lake_integration tests/lake_integration

.PHONY: search-up search-down search-init search-stream search-inspect search-query
.PHONY: search-reindex search-integration-test
search-up:
	$(PY) -m lake.main --check-config
	$(COMPOSE) --profile lake --profile search up -d --build --wait --wait-timeout 240

search-down:
	$(COMPOSE) --profile lake --profile search down

search-init:
	$(PY) -m search.main init

search-stream:
	CONFIGSTREAM_LAKE_ENABLED=true CONFIGSTREAM_SEARCH_ENABLED=true $(PY) -m spark.streaming.main $(SPARK_ARGS)

search-inspect:
	$(PY) -m search.main inspect

search-query:
	$(PY) -m search.main query $(SEARCH_ARGS)

search-reindex:
	$(PY) -m search.reindex $(SEARCH_ARGS)

search-integration-test:
	$(PY) -m pytest -m search_integration tests/search_integration

.PHONY: api-run api-integration-test
api-run:
	$(PY) -m api.main

api-integration-test:
	$(PY) -m pytest -m api_integration tests/api_integration

.PHONY: analytics-run analytics-inspect benchmark-smoke
analytics-run:
	CONFIGSTREAM_LAKE_ENABLED=true $(PY) -m analytics.main $(ANALYTICS_ARGS)

analytics-inspect:
	CONFIGSTREAM_LAKE_ENABLED=true $(PY) -m analytics.main --inspect $(ANALYTICS_ARGS)

benchmark-smoke:
	$(PY) -m experiments.benchmarks.main --benchmark-id smoke --assets 500 --versions-per-asset 20 $(BENCHMARK_ARGS)
