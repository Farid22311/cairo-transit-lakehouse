SHELL := /bin/bash
export PYTHONPATH := $(CURDIR)/src
export LAKE_ROOT ?= $(CURDIR)/data
START ?= 2026-10-01
END   ?= 2026-11-29
DAYS  ?= 60

.PHONY: install data pipeline snapshots dbt quality test lint all clean up down

install:            ## install Python deps
	pip install -r requirements-dev.txt

data:               ## generate the synthetic landing zone
	python -m ctl.generate --start $(START) --days $(DAYS)

pipeline:           ## bronze -> silver -> gold for every day (one Spark session)
	python -m ctl.pipeline --start $(START) --end $(END)

snapshots:          ## replay the SCD2 snapshot day by day, in order
	mkdir -p $(LAKE_ROOT)/warehouse
	cd dbt && for d in $$(python -c "import datetime as t;s=t.date.fromisoformat('$(START)');e=t.date.fromisoformat('$(END)');print(' '.join(str(s+t.timedelta(i)) for i in range((e-s).days+1)))"); do \
	  dbt snapshot --profiles-dir . --vars "{snapshot_ds: '$$d'}" --quiet || exit 1; done

dbt:                ## build + test all dbt models
	mkdir -p $(LAKE_ROOT)/warehouse
	cd dbt && dbt build --profiles-dir . --exclude resource_type:snapshot

quality:            ## run the quality gate for every day
	for f in $(LAKE_ROOT)/reports/silver/*.json; do d=$$(basename $$f .json); python -m ctl.quality --ds $$d > /dev/null || echo "FAILED $$d"; done

test:               ## unit tests (PySpark transforms + quality gate)
	pytest -q tests

lint:
	ruff check src tests airflow

all: data pipeline snapshots dbt   ## everything, from nothing to marts

up:                 ## start Airflow 3 + Postgres in Docker
	docker compose up -d --build
down:
	docker compose down

clean:
	rm -rf data dbt/target dbt/logs spark-warehouse
