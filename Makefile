SHELL := /bin/bash
LOAD_DATA_MODE ?= parquet
TIMEFRAMES ?= 1m,5m
SCENARIO ?= mixed
DURATION ?= 60
PROFILE ?= glue5
TEST_JSON ?= tests/integration/batch_iceberg.json

.PHONY: help
help:
	@grep -E '^\.PHONY:' Makefile | sed 's/\.PHONY: //' | awk '{print "make " $$0}'

.PHONY: clean
clean:
	find . -iname "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	rm -rf dist build *.egg-info src/*.egg-info .pytest_cache .ruff_cache

.PHONY: lint
lint:
	uv run ruff check --no-fix .

.PHONY: format
format:
	uv run ruff format --check .

.PHONY: typecheck
typecheck:
	uv run pyright

.PHONY: test
test:
	uv run pytest tests/unit tests/integration -m "not evaluation"

.PHONY: test-evaluation
test-evaluation:
	uv run pytest tests/evaluation -m evaluation

.PHONY: build-wheel
build-wheel:
	rm -rf dist
	uv build --wheel --out-dir dist
	@BUILT=$$(ls dist/glue_common-*.whl | head -n 1); \
	cp "$$BUILT" dist/glue_common.whl; \
	echo "Built: $$BUILT -> dist/glue_common.whl"

.PHONY: produce
produce:
	uv run python -m src.producer.stock_ticker --scenario=$(SCENARIO) --duration=$(DURATION)

.PHONY: batch-run
batch-run:
	@echo "Running batch job on AWS with LOAD_DATA_MODE=$(LOAD_DATA_MODE), TIMEFRAMES=$(TIMEFRAMES)"
	@JOB_NAME=$$(cd terraform && terraform output -raw glue_batch_job_name); \
	aws glue start-job-run \
	  --job-name $$JOB_NAME \
	  --arguments '{"--LOAD_DATA_MODE":"$(LOAD_DATA_MODE)","--TIMEFRAMES":"$(TIMEFRAMES)"}'

.PHONY: stream-run
stream-run:
	@JOB_NAME=$$(cd terraform && terraform output -raw glue_stream_job_name); \
	aws glue start-job-run --job-name $$JOB_NAME

.PHONY: test-integration-local
test-integration-local:
	TEST_JSON=$(TEST_JSON) docker compose --profile $(PROFILE) up --abort-on-container-exit

.PHONY: test-integration-aws
test-integration-aws:
	@JOB_NAME=$$(jq -r '.JobName' $(TEST_JSON)); \
	ARGS=$$(jq -c '.Arguments' $(TEST_JSON)); \
	aws glue start-job-run --job-name $$JOB_NAME --arguments "$$ARGS"

.PHONY: tf-fmt
tf-fmt:
	cd terraform && terraform fmt -recursive -check

.PHONY: tf-validate
tf-validate:
	cd terraform && terraform init -backend=false -input=false && terraform validate

.PHONY: tf-plan
tf-plan:
	cd terraform && terraform plan

.PHONY: tf-apply
tf-apply:
	cd terraform && terraform apply

.PHONY: tf-destroy
tf-destroy:
	cd terraform && terraform destroy

.PHONY: changelog
changelog:
	uv run git-cliff --config pyproject.toml --output CHANGELOG.md

.PHONY: major minor patch
major:
	uv run bump-my-version bump major
	$(MAKE) changelog

minor:
	uv run bump-my-version bump minor
	$(MAKE) changelog

patch:
	uv run bump-my-version bump patch
	$(MAKE) changelog
