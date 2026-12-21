"""Landing: copy source extracts, unchanged, into the raw zone of the lake.

Layout: <lake>/raw/<dataset>/batch_id=<batch_id>/<file>.csv

Raw files are immutable. Every later stage reads from here, so any batch can be
replayed from the exact bytes the source system delivered.
"""

from __future__ import annotations

import logging
import shutil
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

from finpipe.config import DATASETS, Settings

log = logging.getLogger(__name__)


def new_batch_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def raw_path(settings: Settings, dataset: str, batch_id: str) -> str:
    return settings.lake_path("raw", dataset, f"batch_id={batch_id}")


def _s3_client(settings: Settings):
    import boto3  # imported lazily: only needed when the lake is on S3

    return boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        region_name=settings.s3_region,
    )


def land_raw(settings: Settings, batch_id: str) -> dict[str, str]:
    """Upload every expected extract for this batch. Fails if one is missing."""
    missing = [d for d in DATASETS if not (settings.source_dir / f"{d}.csv").exists()]
    if missing:
        raise FileNotFoundError(f"Source extracts missing in {settings.source_dir}: {', '.join(missing)}")

    landed: dict[str, str] = {}
    if settings.lake_is_s3:
        s3 = _s3_client(settings)
        bucket = urlparse(settings.lake_root).netloc
        prefix = urlparse(settings.lake_root).path.strip("/")
        existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
        if bucket not in existing:
            s3.create_bucket(Bucket=bucket)
        for d in DATASETS:
            key = "/".join(p for p in [prefix, "raw", d, f"batch_id={batch_id}", f"{d}.csv"] if p)
            s3.upload_file(str(settings.source_dir / f"{d}.csv"), bucket, key)
            landed[d] = f"s3a://{bucket}/{key}"
    else:
        for d in DATASETS:
            target = Path(raw_path(settings, d, batch_id))
            target.mkdir(parents=True, exist_ok=True)
            shutil.copy2(settings.source_dir / f"{d}.csv", target / f"{d}.csv")
            landed[d] = str(target / f"{d}.csv")
    for d, path in landed.items():
        log.info("Landed %s -> %s", d, path)
    return landed
