.PHONY: setup test local-run dashboard up demo airflow down clean

PY ?= python3

setup:            ## create a virtualenv with runtime and test dependencies
	$(PY) -m venv .venv && .venv/bin/pip install -r requirements-dev.txt

test:             ## unit + end-to-end tests (end-to-end needs a local PostgreSQL)
	.venv/bin/python -m pytest -q

local-run:        ## generate data and run the whole pipeline on this machine (local lake + local PostgreSQL)
	.venv/bin/python -m finpipe.cli generate
	.venv/bin/python -m finpipe.cli run

dashboard:        ## dashboard against the configured warehouse
	.venv/bin/streamlit run dashboard/app.py

up:               ## start object store, warehouse and dashboard containers
	docker compose up -d --build object-store warehouse dashboard

demo: up          ## full containerized run: generate data, run every stage, open http://localhost:8501
	docker compose run --rm pipeline generate --transactions $${DEMO_TRANSACTIONS:-100000}
	docker compose run --rm pipeline run

airflow: up       ## Airflow UI on http://localhost:8080 with the daily DAG
	docker compose --profile airflow up -d

down:
	docker compose --profile airflow --profile jobs down

clean:            ## stop everything and delete the container volumes (lake, warehouse, source)
	docker compose --profile airflow --profile jobs down -v
