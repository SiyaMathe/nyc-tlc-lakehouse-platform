SHELL := /bin/bash
MONTHS ?= 2021-01..2021-03
export TLC_DATA_DIR ?= $(CURDIR)/data

.PHONY: setup ingest backfill dbt-build dbt-test reconcile sla benchmark compact catalog test lint typecheck run history

setup:          ## create .venv with all dev tools
	python -m venv .venv && .venv/bin/pip install -U pip && .venv/bin/pip install -e ".[dev]"

ingest:         ## load months (skips unchanged); MONTHS=2024-01..2024-03 TLC_SOURCE=official
	tlc ingest $(MONTHS)

backfill:       ## force re-run a range, e.g. make backfill MONTHS=2021-02
	tlc backfill $(MONTHS)

dbt-build:      ## seeds, snapshot, models and tests (incremental)
	cd dbt && dbt build --profiles-dir .

dbt-test:
	cd dbt && dbt test --profiles-dir .

reconcile:      ## Silver vs marts, exact
	tlc reconcile-marts $(MONTHS)

sla:
	tlc sla-check

run: ingest dbt-build reconcile sla   ## the whole pipeline, like the Airflow DAG

benchmark:      ## scan benchmarks -> benchmarks/RESULTS.md
	tlc benchmark

compact:
	tlc compact

catalog:
	tlc catalog-validate

history:
	tlc history silver

test:
	pytest

typecheck:      ## mypy --strict over src/
	mypy

lint:
	ruff check src tests orchestration && ruff format --check src tests orchestration
	mypy
	cd dbt && dbt parse --profiles-dir .
