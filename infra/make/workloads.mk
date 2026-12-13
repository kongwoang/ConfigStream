# Source adapters, batch analysis and reproducible experiments.
.PHONY: dataset-fetch dataset-inspect workload-generate
dataset-fetch dataset-inspect:
	$(PY) -m workloads.main $(patsubst dataset-%,%,$@) $(DATASET_ARGS)

workload-generate:
	$(PY) -m workloads.main generate $(WORKLOAD_ARGS)

.PHONY: observed-fetch observed-inspect observed-replay empirical-report calibration-generate
observed-fetch observed-inspect observed-replay:
	$(PY) -m workloads.observed_main $(patsubst observed-%,%,$@) $(OBSERVED_ARGS)

empirical-report:
	$(PY) -m workloads.observed_main report $(OBSERVED_ARGS)

calibration-generate:
	$(PY) -m workloads.observed_main generate --profile observed-calibrated $(OBSERVED_ARGS)

TERRADS_ACTIONS := fetch verify inspect sample history replay report audit validate smoke
TERRADS_TARGETS := $(addprefix terrads-,$(TERRADS_ACTIONS))
.PHONY: $(TERRADS_TARGETS)
$(TERRADS_TARGETS):
	$(PY) -m workloads.terrads_main $(patsubst terrads-%,%,$@) $(TERRADS_ARGS)

.PHONY: rpki-oracle rpki-local rpki-publish rpki-stream rpki-reconstruct
rpki-oracle rpki-local rpki-publish rpki-stream rpki-reconstruct:
	$(PY) -m workloads.rpki_main $(patsubst rpki-%,%,$@) $(RPKI_ARGS)

.PHONY: analytics-run analytics-inspect analytics-test
analytics-run:
	CONFIGSTREAM_LAKE_ENABLED=true $(PY) -m analytics.main $(ANALYTICS_ARGS)

analytics-inspect:
	CONFIGSTREAM_LAKE_ENABLED=true $(PY) -m analytics.main --inspect $(ANALYTICS_ARGS)

analytics-test:
	$(PY) -m pytest tests/spark/test_analytics.py tests/unit/test_analytics_config.py

.PHONY: benchmark-smoke benchmark-main benchmark-stress benchmark-report
benchmark-smoke:
	$(PY) -m benchmarks.main --benchmark-id smoke --assets 500 --versions-per-asset 20 $(BENCHMARK_ARGS)

benchmark-main:
	$(PY) -m benchmarks.main --benchmark-id main --assets 10000 --versions-per-asset 100 --rate 1000 --driver-memory 2g --max-offsets 50000 $(BENCHMARK_ARGS)

benchmark-stress:
	$(PY) -m benchmarks.main --benchmark-id stress --assets 50000 --versions-per-asset 100 --rate 1000 --driver-memory 2g --max-offsets 50000 --max-seconds 7200 $(BENCHMARK_ARGS)

benchmark-report:
	$(PY) -m benchmarks.report $(BENCHMARK_REPORT_ARGS)

.PHONY: feasibility-test feasibility-report phase16-test phase16-coordinate-proof
.PHONY: phase10-integration-test phase11-integration-test phase12-integration-test phase17-integration-test
feasibility-test:
	$(PY) -m pytest tests/unit/test_feasibility*.py

feasibility-report:
	$(PY) -m workloads.feasibility_report

phase10-integration-test:
	$(PY) -m pytest -m phase10_integration tests/phase10_integration

phase11-integration-test:
	$(PY) -m pytest -m phase11_integration tests/phase11_integration

phase12-integration-test:
	$(PY) -m pytest -m phase12_integration tests/phase12_integration

phase16-test:
	$(PY) -m pytest tests/unit/test_temporal_contracts.py

phase16-coordinate-proof:
	$(PY) -m scripts.phase16_coordinate_probe --parser-dir .cache/phase16/parser --output .cache/phase16/coordinate-proof.json

phase17-integration-test:
	$(PY) -m pytest tests/phase17_integration
