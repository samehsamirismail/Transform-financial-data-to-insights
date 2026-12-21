"""Quality gate: validate raw extracts before any processing.

Two kinds of checks run on every batch:

* Dataset checks (fatal). Required columns present, file not empty. A failure
  stops the run immediately.
* Row rules. Each rule is a boolean Spark expression that is true when the row
  is valid. A row that fails any rule of severity "error" is rejected: it still
  goes to bronze for audit, flagged, but never reaches silver. Rules of
  severity "warn" are only counted.

The batch fails if the share of rejected rows in any dataset is above
DQ_MAX_ERROR_RATE. Nothing is written to bronze for a failed batch.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import Window
from pyspark.sql import functions as F

from finpipe.config import DATASETS, Settings
from finpipe.ingest import raw_path
from finpipe.standardize import (
    MAX_AMOUNT,
    TRANSACTION_TYPES,
    clean_str,
    parse_decimal,
    parse_timestamp,
    upper_code,
)

log = logging.getLogger(__name__)

REQUIRED_COLUMNS = {
    "transactions": ["transaction_id", "account_id", "merchant_id", "transaction_ts", "amount", "currency",
                     "transaction_type", "channel", "country_code", "city", "device_id", "status"],
    "customers": ["customer_id", "first_name", "last_name", "email", "date_of_birth", "country_code", "city",
                  "segment", "kyc_risk_rating", "created_at"],
    "accounts": ["account_id", "customer_id", "account_type", "status", "opened_at"],
    "merchants": ["merchant_id", "merchant_name", "mcc", "category", "country_code", "city"],
    "fx_rates": ["rate_date", "currency", "rate_to_usd"],
    "fraud_labels": ["transaction_id", "fraud_type", "reported_at"],
}


class QualityGateError(RuntimeError):
    """Raised when a batch fails the quality gate."""


@dataclass(frozen=True)
class Rule:
    name: str
    severity: str  # "error" rejects the row, "warn" only reports it
    description: str
    check: Callable[[], Column]  # True when the row is valid


def _or_unparsed(parsed: Column, check: Column) -> Column:
    """Each problem is reported by one rule: range checks skip values that did not parse."""
    return parsed.isNull() | check


def _not_null(col: str) -> Rule:
    return Rule(f"{col}_not_null", "error", f"{col} is present", lambda: clean_str(col).isNotNull())


def _unique(col: str, severity: str = "error") -> Rule:
    # Uses the helper column added by _with_dup_counts.
    return Rule(f"{col}_unique", severity, f"{col} appears once in the batch", lambda: (F.col(f"_dup_{col}") <= 1) | clean_str(col).isNull())


RULES: dict[str, list[Rule]] = {
    "transactions": [
        _not_null("transaction_id"),
        _not_null("account_id"),
        _not_null("merchant_id"),
        Rule("transaction_ts_parseable", "error", "timestamp matches a supported format",
             lambda: parse_timestamp("transaction_ts").isNotNull()),
        Rule("transaction_ts_not_future", "error", "timestamp is not more than one day in the future",
             lambda: _or_unparsed(parse_timestamp("transaction_ts"),
                                  parse_timestamp("transaction_ts") <= F.current_timestamp() + F.expr("INTERVAL 1 DAY"))),
        Rule("amount_parseable", "error", "amount is numeric", lambda: parse_decimal("amount").isNotNull()),
        Rule("amount_in_range", "error", f"0 < amount <= {MAX_AMOUNT:,}",
             lambda: _or_unparsed(parse_decimal("amount"), parse_decimal("amount").between(0.01, MAX_AMOUNT))),
        Rule("currency_known", "error", "currency has an FX rate", lambda: F.col("_currency_known") | upper_code("currency").isNull()),
        Rule("transaction_type_valid", "error", f"type is one of {', '.join(TRANSACTION_TYPES)}",
             lambda: upper_code("transaction_type").isin(*TRANSACTION_TYPES)),
        Rule("account_exists", "error", "account_id is in the accounts extract", lambda: F.col("_account_known") | clean_str("account_id").isNull()),
        Rule("merchant_exists", "error", "merchant_id is in the merchants extract", lambda: F.col("_merchant_known") | clean_str("merchant_id").isNull()),
        # Exact re-sends are normal; silver removes them. Only reported here.
        _unique("transaction_id", severity="warn"),
    ],
    "customers": [_not_null("customer_id"), _unique("customer_id"), _not_null("country_code")],
    "accounts": [
        _not_null("account_id"), _unique("account_id"), _not_null("customer_id"),
        Rule("customer_exists", "error", "customer_id is in the customers extract", lambda: F.col("_customer_known") | clean_str("customer_id").isNull()),
    ],
    "merchants": [
        _not_null("merchant_id"), _unique("merchant_id"),
        Rule("mcc_is_4_digits", "error", "MCC is a 4 digit code", lambda: clean_str("mcc").rlike(r"^\d{4}$")),
    ],
    "fx_rates": [
        Rule("rate_date_parseable", "error", "rate_date is a date", lambda: F.try_to_date(clean_str("rate_date")).isNotNull()),
        Rule("rate_positive", "error", "rate_to_usd > 0",
             lambda: parse_decimal("rate_to_usd", "decimal(18,8)") > 0),
        _not_null("currency"),
    ],
    "fraud_labels": [
        _not_null("transaction_id"),
        Rule("reported_at_parseable", "error", "reported_at is a timestamp",
             lambda: parse_timestamp("reported_at").isNotNull()),
    ],
}


def read_raw(spark: SparkSession, settings: Settings, dataset: str, batch_id: str) -> DataFrame:
    # Everything is read as string: typing happens in silver, after validation.
    return (
        spark.read.option("header", True).option("inferSchema", False).option("mode", "PERMISSIVE")
        .csv(raw_path(settings, dataset, batch_id))
        .withColumn("source_file", F.col("_metadata.file_path"))
    )


def _with_dup_counts(df: DataFrame, dataset: str) -> DataFrame:
    for rule in RULES[dataset]:
        if rule.name.endswith("_unique"):
            col = rule.name.removesuffix("_unique")
            df = df.withColumn(f"_dup_{col}", F.count(F.lit(1)).over(Window.partitionBy(clean_str(col))))
    return df


def _flag_membership(df: DataFrame, key: str, ref: DataFrame, ref_key: str, flag: str) -> DataFrame:
    keys = ref.select(clean_str(ref_key).alias("_k"), F.lit(True).alias(flag)).where("_k IS NOT NULL").distinct()
    return (
        df.join(F.broadcast(keys), clean_str(key) == F.col("_k"), "left")
        .drop("_k")
        .withColumn(flag, F.coalesce(F.col(flag), F.lit(False)))
    )


def annotate(dataset: str, df: DataFrame, raw: dict[str, DataFrame]) -> DataFrame:
    """Add dq_errors (array of failed rule names) and dq_passed to every row."""
    if dataset == "transactions":
        df = _flag_membership(df, "account_id", raw["accounts"], "account_id", "_account_known")
        df = _flag_membership(df, "merchant_id", raw["merchants"], "merchant_id", "_merchant_known")
        currencies = raw["fx_rates"].select(upper_code("currency").alias("_c"))
        df = df.withColumn("_ccy", upper_code("currency"))
        df = _flag_membership(df, "_ccy", currencies, "_c", "_currency_known").drop("_ccy")
    elif dataset == "accounts":
        df = _flag_membership(df, "customer_id", raw["customers"], "customer_id", "_customer_known")
    df = _with_dup_counts(df, dataset)

    rules = RULES[dataset]
    failed = [F.when(~F.coalesce(r.check(), F.lit(False)), F.lit(r.name)) for r in rules]
    errors = [F.when(~F.coalesce(r.check(), F.lit(False)), F.lit(r.name)) for r in rules if r.severity == "error"]
    helper_cols = [c for c in df.columns if c.startswith("_") and c != "_metadata"]
    return (
        df.withColumn("dq_failed_rules", F.array_compact(F.array(*failed)))
        .withColumn("dq_passed", F.size(F.array_compact(F.array(*errors))) == 0)
        .drop(*helper_cols)
    )


def check_columns(dataset: str, df: DataFrame) -> list[str]:
    return [c for c in REQUIRED_COLUMNS[dataset] if c not in df.columns]


def validate_batch(spark: SparkSession, settings: Settings, batch_id: str) -> tuple[dict, dict[str, DataFrame]]:
    """Run every check on a landed batch. Returns the report and the annotated frames.

    Raises QualityGateError when a fatal check fails or a reject rate is too high.
    The report is returned (and attached to the exception) either way, so the
    caller can persist it.
    """
    raw = {d: read_raw(spark, settings, d, batch_id) for d in DATASETS}
    report: dict = {
        "batch_id": batch_id,
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "max_error_rate": settings.dq_max_error_rate,
        "datasets": {},
        "passed": True,
    }
    annotated: dict[str, DataFrame] = {}
    problems: list[str] = []

    for dataset in DATASETS:
        missing = check_columns(dataset, raw[dataset])
        if missing:
            problems.append(f"{dataset}: missing columns {missing}")
            report["datasets"][dataset] = {"fatal": f"missing columns {missing}"}
            continue

        df = annotate(dataset, raw[dataset], raw).cache()
        rules = RULES[dataset]
        aggs = [F.count(F.lit(1)).alias("total"), F.sum((~F.col("dq_passed")).cast("int")).alias("rejected")]
        aggs += [F.sum(F.array_contains("dq_failed_rules", r.name).cast("int")).alias(r.name) for r in rules]
        stats = df.agg(*aggs).first().asDict()
        total, rejected = stats["total"], stats["rejected"] or 0
        rate = rejected / total if total else 1.0
        report["datasets"][dataset] = {
            "total_rows": total,
            "rejected_rows": rejected,
            "reject_rate": round(rate, 6),
            "rules": [
                {"rule": r.name, "severity": r.severity, "description": r.description,
                 "failed_rows": stats[r.name] or 0}
                for r in rules
            ],
        }
        if total == 0:
            problems.append(f"{dataset}: no rows")
        elif rate > settings.dq_max_error_rate:
            problems.append(f"{dataset}: reject rate {rate:.2%} is above {settings.dq_max_error_rate:.2%}")
        annotated[dataset] = df

    if problems:
        report["passed"] = False
        report["problems"] = problems
    write_report(spark, settings, report)
    log.info("Quality report for batch %s: %s", batch_id, json.dumps(report["datasets"], default=str)[:2000])
    if problems:
        err = QualityGateError("Quality gate failed: " + "; ".join(problems))
        err.report = report  # type: ignore[attr-defined]
        raise err
    return report, annotated


def write_report(spark: SparkSession, settings: Settings, report: dict) -> None:
    path = settings.lake_path("_dq_reports", f"batch_id={report['batch_id']}")
    spark.createDataFrame([(json.dumps(report, indent=2),)], "value string").coalesce(1).write.mode(
        "overwrite"
    ).text(path)
