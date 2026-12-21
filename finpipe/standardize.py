"""Parsing and normalization expressions shared by the quality gate and silver.

The gate uses the same parsers silver uses, so "passes validation" means
exactly "silver can standardize this value". Every parser is null-safe and
never raises under Spark's ANSI mode: a value that cannot be parsed becomes
null and is caught by a rule.
"""

from __future__ import annotations

from pyspark.sql import Column
from pyspark.sql import functions as F

TIMESTAMP_FORMATS = ("yyyy-MM-dd'T'HH:mm:ss'Z'", "yyyy-MM-dd HH:mm:ss", "dd/MM/yyyy HH:mm:ss", "yyyy-MM-dd")

CHANNEL_MAP = {
    "POS": "POS", "CARD_PRESENT": "POS", "IN-STORE": "POS",
    "ONLINE": "ONLINE", "ECOM": "ONLINE", "E-COMMERCE": "ONLINE", "WEB": "ONLINE",
    "ATM": "ATM",
    "MOBILE": "MOBILE", "APP": "MOBILE",
}
TRANSACTION_TYPES = ("PURCHASE", "REFUND", "WITHDRAWAL", "TRANSFER")
MAX_AMOUNT = 1_000_000


def clean_str(c: str | Column) -> Column:
    """Trim, and turn empty strings into null."""
    col = F.trim(F.col(c) if isinstance(c, str) else c)
    return F.when(col == "", None).otherwise(col)


def upper_code(c: str) -> Column:
    return F.upper(clean_str(c))


def parse_timestamp(c: str) -> Column:
    raw = clean_str(c)
    epoch = F.when(raw.rlike(r"^\d{9,10}$"), F.timestamp_seconds(raw.try_cast("long")))
    return F.coalesce(epoch, *[F.try_to_timestamp(raw, F.lit(fmt)) for fmt in TIMESTAMP_FORMATS])


def parse_decimal(c: str, precision: str = "decimal(18,2)") -> Column:
    return F.regexp_replace(clean_str(c), ",", "").try_cast(precision)


def normalize_channel(c: str) -> Column:
    key = upper_code(c)
    mapping = F.create_map(*[F.lit(x) for kv in CHANNEL_MAP.items() for x in kv])
    return F.coalesce(mapping[key], F.lit("UNKNOWN"))
