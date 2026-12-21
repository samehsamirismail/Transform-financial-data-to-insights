"""Daily financial transactions pipeline.

Each stage runs in its own container from the finpipe image, so Airflow needs
no Spark or Java. The Airflow run timestamp becomes the batch id, which makes
every stage of a run work on the same landed files and lets any run be
re-executed on its own.

    ingest -> validate -> bronze -> silver -> gold -> load
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG, chain
from docker.types import Mount

IMAGE = os.getenv("FINPIPE_IMAGE", "finpipe:latest")
NETWORK = os.getenv("FINPIPE_NETWORK", "finpipe_default")
SOURCE_VOLUME = os.getenv("FINPIPE_SOURCE_VOLUME", "finpipe_source")
FORWARDED_ENV = ("SOURCE_DIR", "LAKE_ROOT", "S3_ENDPOINT", "PG_HOST", "PG_PORT", "PG_DB", "PG_USER",
                 "DQ_MAX_ERROR_RATE", "FRAUD_SCORE_THRESHOLD")
SECRET_ENV = ("S3_ACCESS_KEY", "S3_SECRET_KEY", "PG_PASSWORD")
STAGES = ("ingest", "validate", "bronze", "silver", "gold", "load")

with DAG(
    dag_id="financial_transactions_pipeline",
    description="Raw transactions -> quality gate -> bronze -> silver -> gold -> warehouse",
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,  # silver and gold rebuild from all batches, so runs must not overlap
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5), "execution_timeout": timedelta(hours=2)},
    tags=["finance", "fraud", "spark"],
) as dag:
    tasks = [
        DockerOperator(
            task_id=stage,
            image=IMAGE,
            command=[stage, "--batch-id", "{{ ts_nodash }}Z"],
            network_mode=NETWORK,
            environment={k: os.environ[k] for k in FORWARDED_ENV if k in os.environ},
            private_environment={k: os.environ[k] for k in SECRET_ENV if k in os.environ},
            mounts=[Mount(target="/data/source", source=SOURCE_VOLUME, type="volume")],
            mount_tmp_dir=False,
            auto_remove="success",
            # A failed quality gate is a data problem; retrying the same files will not fix it.
            retries=0 if stage == "validate" else 2,
        )
        for stage in STAGES
    ]
    chain(*tasks)
