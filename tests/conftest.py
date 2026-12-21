from __future__ import annotations

import csv
from pathlib import Path

import pytest

from finpipe.config import Settings
from finpipe.ingest import raw_path
from finpipe.quality import REQUIRED_COLUMNS
from finpipe.spark import build_spark


@pytest.fixture(scope="session")
def spark():
    # Same builder as production (so the JDBC driver is on the classpath), smaller footprint.
    session = build_spark(Settings(spark_master="local[2]", spark_shuffle_partitions=2), "finpipe-tests")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(source_dir=tmp_path / "source", lake_root=str(tmp_path / "lake"))


def tx(**overrides) -> dict:
    row = {
        "transaction_id": "T1", "account_id": "A1", "merchant_id": "M1", "transaction_ts": "2026-11-01T10:00:00Z",
        "amount": "100.00", "currency": "SAR", "transaction_type": "PURCHASE", "channel": "POS",
        "country_code": "SA", "city": "Riyadh", "device_id": "", "status": "APPROVED",
    }
    row.update(overrides)
    return row


REFERENCE = {
    "customers": [{"customer_id": "C1", "first_name": "Sara", "last_name": "Ali", "email": "sara.ali@example.com",
                   "date_of_birth": "1990-05-01", "country_code": "SA", "city": "Riyadh", "segment": "RETAIL",
                   "kyc_risk_rating": "LOW", "created_at": "2020-01-01 00:00:00"}],
    "accounts": [{"account_id": "A1", "customer_id": "C1", "account_type": "DEBIT_CARD", "status": "ACTIVE",
                  "opened_at": "2020-01-02"}],
    "merchants": [{"merchant_id": "M1", "merchant_name": "Palm Market 1", "mcc": "5411", "category": "Grocery",
                   "country_code": "SA", "city": "Riyadh"},
                  {"merchant_id": "M2", "merchant_name": "Star Casino 2", "mcc": "7995", "category": "Gambling",
                   "country_code": "AE", "city": "Dubai"}],
    "fx_rates": [{"rate_date": "2026-11-01", "currency": c, "rate_to_usd": r}
                 for c, r in [("USD", "1.0"), ("SAR", "0.266667"), ("AED", "0.272294")]],
    "fraud_labels": [{"transaction_id": "T1", "fraud_type": "card_testing", "reported_at": "2026-11-10 09:00:00"}],
}


def write_raw(settings: Settings, batch_id: str, transactions: list[dict], **datasets: list[dict]) -> None:
    """Write a raw batch by hand: given transactions plus default reference data."""
    data = {**REFERENCE, **datasets, "transactions": transactions}
    for name, rows in data.items():
        folder = Path(raw_path(settings, name, batch_id))
        folder.mkdir(parents=True, exist_ok=True)
        fields = list(rows[0]) if rows else REQUIRED_COLUMNS[name]
        with open(folder / f"{name}.csv", "w", newline="") as fh:
            w = csv.DictWriter(fh, fieldnames=fields)
            w.writeheader()
            w.writerows(rows)
