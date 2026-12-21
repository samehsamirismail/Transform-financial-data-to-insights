"""Runtime settings, all read from environment variables.

Defaults run everything on the local filesystem with a local Postgres, so the
pipeline works on a laptop with no containers. Docker Compose overrides them to
use the S3 object store and the containerized warehouse.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# Datasets the source system delivers on every batch.
DATASETS = ("transactions", "customers", "accounts", "merchants", "fx_rates", "fraud_labels")

REPORTING_CURRENCY = "USD"


def _env(name: str, default: str) -> str:
    return os.getenv(name, default)


@dataclass(frozen=True)
class Settings:
    # Where the source extracts are dropped before ingestion.
    source_dir: Path = field(default_factory=lambda: Path(_env("SOURCE_DIR", str(ROOT / "data" / "source"))))
    # Lake root. Either a local path ("/data/lake") or an S3 URI ("s3a://lake").
    lake_root: str = field(default_factory=lambda: _env("LAKE_ROOT", str(ROOT / "data" / "lake")))

    s3_endpoint: str = field(default_factory=lambda: _env("S3_ENDPOINT", "http://localhost:8333"))
    s3_access_key: str = field(default_factory=lambda: _env("S3_ACCESS_KEY", ""))
    s3_secret_key: str = field(default_factory=lambda: _env("S3_SECRET_KEY", ""))
    s3_region: str = field(default_factory=lambda: _env("S3_REGION", "us-east-1"))

    pg_host: str = field(default_factory=lambda: _env("PG_HOST", "localhost"))
    pg_port: int = field(default_factory=lambda: int(_env("PG_PORT", "5432")))
    pg_db: str = field(default_factory=lambda: _env("PG_DB", "warehouse"))
    pg_user: str = field(default_factory=lambda: _env("PG_USER", "postgres"))
    pg_password: str = field(default_factory=lambda: _env("PG_PASSWORD", "postgres"))

    spark_master: str = field(default_factory=lambda: _env("SPARK_MASTER", "local[*]"))
    spark_shuffle_partitions: int = field(default_factory=lambda: int(_env("SPARK_SHUFFLE_PARTITIONS", "8")))

    # Quality gate: a batch whose share of rejected rows is above this fails the run.
    dq_max_error_rate: float = field(default_factory=lambda: float(_env("DQ_MAX_ERROR_RATE", "0.05")))
    # Fraud score (0 to 100) at or above which a transaction is flagged for review.
    fraud_score_threshold: int = field(default_factory=lambda: int(_env("FRAUD_SCORE_THRESHOLD", "50")))

    @property
    def lake_is_s3(self) -> bool:
        return self.lake_root.startswith("s3a://")

    def lake_path(self, *parts: str) -> str:
        return "/".join([self.lake_root.rstrip("/"), *parts])

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.pg_host}:{self.pg_port}/{self.pg_db}"

    @property
    def pg_conninfo(self) -> str:
        return (
            f"host={self.pg_host} port={self.pg_port} dbname={self.pg_db} "
            f"user={self.pg_user} password={self.pg_password}"
        )


def get_settings() -> Settings:
    return Settings()
