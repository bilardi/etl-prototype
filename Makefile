# ETL prototype makefile

SHELL := /bin/bash
LOAD_DATA_MODE ?= parquet
TIMEFRAMES ?= 1m,5m
SCENARIO ?= mixed
DURATION ?= 60
PROFILE ?= glue5
TEST_JSON ?= tests/integration/batch_iceberg.json

.PHONY: help # print this help list
help:
	grep PHONY Makefile | sed 's/.PHONY: /make /' | grep -v grep

.PHONY: clean # remove packaging files and caches
clean:
	find . -iname "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	rm -rf dist build *.egg-info src/*.egg-info .pytest_cache .ruff_cache

.PHONY: lint # ruff check, no auto-fix
lint:
	uv run ruff check --no-fix .

.PHONY: format # ruff format, check-only
format:
	uv run ruff format --check .

.PHONY: typecheck # pyright on src + tests
typecheck:
	uv run pyright

.PHONY: test # pytest unit + integration, excluding evaluation
test:
	uv run pytest tests/unit tests/integration -m "not evaluation"

.PHONY: test-evaluation # pytest evaluation against a live AWS deploy
test-evaluation:
	uv run pytest tests/evaluation -m evaluation

.PHONY: build-wheel # build the glue_common wheel under dist/
build-wheel:
	rm -rf dist
	uv build --wheel --out-dir dist

.PHONY: produce # run the stock ticker producer (SCENARIO, DURATION env)
produce:
	uv run python -m src.producer.stock_ticker --scenario=$(SCENARIO) --duration=$(DURATION)

.PHONY: batch-run # start the Glue batch OHLC job on AWS (LOAD_DATA_MODE, TIMEFRAMES env)
batch-run:
	@echo "Running batch job on AWS with LOAD_DATA_MODE=$(LOAD_DATA_MODE), TIMEFRAMES=$(TIMEFRAMES)"
	@JOB_NAME=$$(cd terraform && terraform output -raw glue_batch_job_name); \
	aws glue start-job-run \
	  --job-name $$JOB_NAME \
	  --arguments '{"--LOAD_DATA_MODE":"$(LOAD_DATA_MODE)","--TIMEFRAMES":"$(TIMEFRAMES)"}'

.PHONY: stream-run # start the Glue streaming anomaly job on AWS
stream-run:
	@JOB_NAME=$$(cd terraform && terraform output -raw glue_stream_job_name); \
	aws glue start-job-run --job-name $$JOB_NAME

.PHONY: test-integration-local # run an integration test via docker compose (TEST_JSON, PROFILE env)
test-integration-local:
	TEST_JSON=$(TEST_JSON) docker compose --profile $(PROFILE) up --abort-on-container-exit

.PHONY: test-integration-aws # run an integration test via aws glue start-job-run (TEST_JSON env)
test-integration-aws:
	@JOB_NAME=$$(jq -r '.JobName' $(TEST_JSON)); \
	ARGS=$$(jq -c '.Arguments' $(TEST_JSON)); \
	aws glue start-job-run --job-name $$JOB_NAME --arguments "$$ARGS"

.PHONY: tf-fmt # terraform fmt -recursive -check
tf-fmt:
	cd terraform && terraform fmt -recursive -check

.PHONY: tf-validate # terraform init -backend=false + validate (no AWS call)
tf-validate:
	cd terraform && terraform init -backend=false -input=false && terraform validate

.PHONY: tf-plan # terraform plan, read-only diff between desired and live state
tf-plan:
	cd terraform && terraform plan

.PHONY: tf-apply # terraform apply, create or update AWS resources
tf-apply:
	cd terraform && terraform apply

.PHONY: tf-destroy # terraform destroy, tear down AWS resources
tf-destroy:
	cd terraform && terraform destroy

.PHONY: major minor patch # update version, CHANGELOG.md and push with also tags
major:
	$(MAKE) release PART=major

minor:
	$(MAKE) release PART=minor

patch:
	$(MAKE) release PART=patch

release:
	uv run bump-my-version bump $(PART)
	$(MAKE) changelog
	git tag -f v$$(uv run python -c "from glue_common import __version__; print(__version__)")
	git push && git push --tags --force

.PHONY: changelog # update CHANGELOG.md and amend it on the commit
changelog:
	uv run git-cliff --config pyproject.toml --output CHANGELOG.md
	sed -i 's/<!-- [0-9]* -->//g' CHANGELOG.md
	git add CHANGELOG.md
	git commit --amend --no-edit
