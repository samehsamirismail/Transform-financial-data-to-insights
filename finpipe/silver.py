"""Silver: typed, cleaned, de-duplicated and conformed data.

Reads only rows that passed the quality gate, from every bronze batch, and
rebuilds each silver table:

* strings are parsed into proper types (timestamps in UTC, decimals);
* codes are normalized (currency, type, status, channel spellings);
* duplicates are removed, keeping the most recently ingested version;
* transactions are converted to the reporting currency and linked to the
  owning customer;
* personal data is minimized (email masked, date of birth reduced to an age band).

shortcut: full rebuild of silver from all of bronze on each run. Fine for
millions of rows on one machine; past that, switch to an incremental MERGE on
a table format such as Delta Lake or Apache Iceberg.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from finpipe.bronze import read_bronze
from finpipe.config import Settings
from finpipe.standardize import clean_str, normalize_channel, parse_decimal, parse_timestamp, upper_code

HIGH_RISK_MCCS = ("4829", "6051", "7995")  # money transfer, crypto / quasi cash, gambling


def silver_path(settings: Settings, table: str) -> str:
    return settings.lake_path("silver", table)


def latest(df: DataFrame, keys: list[str]) -> DataFrame:
    """Keep one row per key: the one from the most recent batch."""
    w = Window.partitionBy(*keys).orderBy(F.col("_ingested_at").desc(), F.col("_batch_id").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def build_customers(spark: SparkSession, settings: Settings) -> DataFrame:
    df = read_bronze(spark, settings, "customers")
    dob = F.try_to_date(clean_str("date_of_birth"))
    age = F.floor(F.months_between(F.current_date(), dob) / 12)
    df = df.select(
        clean_str("customer_id").alias("customer_id"),
        F.initcap(F.concat_ws(" ", clean_str("first_name"), clean_str("last_name"))).alias("full_name"),
        # Keep the domain for analysis, hide the mailbox.
        F.regexp_replace(F.lower(clean_str("email")), r"^(.).*(@.*)$", "$1***$2").alias("email_masked"),
        F.when(age < 25, "18-24").when(age < 35, "25-34").when(age < 45, "35-44").when(age < 55, "45-54")
        .when(age < 65, "55-64").when(age >= 65, "65+").otherwise("UNKNOWN").alias("age_band"),
        upper_code("country_code").alias("country_code"),
        F.initcap(clean_str("city")).alias("city"),
        upper_code("segment").alias("segment"),
        upper_code("kyc_risk_rating").alias("kyc_risk_rating"),
        F.to_date(parse_timestamp("created_at")).alias("customer_since"),
        "_batch_id", "_ingested_at",
    )
    return latest(df, ["customer_id"])


def build_accounts(spark: SparkSession, settings: Settings) -> DataFrame:
    df = read_bronze(spark, settings, "accounts").select(
        clean_str("account_id").alias("account_id"),
        clean_str("customer_id").alias("customer_id"),
        upper_code("account_type").alias("account_type"),
        upper_code("status").alias("account_status"),
        F.try_to_date(clean_str("opened_at")).alias("opened_date"),
        "_batch_id", "_ingested_at",
    )
    return latest(df, ["account_id"])


def build_merchants(spark: SparkSession, settings: Settings) -> DataFrame:
    mcc = clean_str("mcc")
    df = read_bronze(spark, settings, "merchants").select(
        clean_str("merchant_id").alias("merchant_id"),
        clean_str("merchant_name").alias("merchant_name"),
        mcc.alias("mcc"),
        F.initcap(clean_str("category")).alias("category"),
        mcc.isin(*HIGH_RISK_MCCS).alias("is_high_risk_mcc"),
        upper_code("country_code").alias("country_code"),
        F.initcap(clean_str("city")).alias("city"),
        "_batch_id", "_ingested_at",
    )
    return latest(df, ["merchant_id"])


def build_fx_rates(spark: SparkSession, settings: Settings) -> DataFrame:
    df = read_bronze(spark, settings, "fx_rates").select(
        F.try_to_date(clean_str("rate_date")).alias("rate_date"),
        upper_code("currency").alias("currency"),
        parse_decimal("rate_to_usd", "decimal(18,8)").alias("rate_to_usd"),
        "_batch_id", "_ingested_at",
    )
    return latest(df, ["rate_date", "currency"])


def build_fraud_labels(spark: SparkSession, settings: Settings) -> DataFrame:
    df = read_bronze(spark, settings, "fraud_labels").select(
        clean_str("transaction_id").alias("transaction_id"),
        F.lower(clean_str("fraud_type")).alias("fraud_type"),
        parse_timestamp("reported_at").alias("reported_at"),
        "_batch_id", "_ingested_at",
    )
    # A chargeback can be reported more than once; the first report counts.
    w = Window.partitionBy("transaction_id").orderBy("reported_at")
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def build_transactions(spark: SparkSession, settings: Settings, accounts: DataFrame, fx: DataFrame) -> DataFrame:
    df = read_bronze(spark, settings, "transactions").select(
        clean_str("transaction_id").alias("transaction_id"),
        clean_str("account_id").alias("account_id"),
        clean_str("merchant_id").alias("merchant_id"),
        parse_timestamp("transaction_ts").alias("transaction_ts"),
        parse_decimal("amount").alias("amount"),
        upper_code("currency").alias("currency"),
        upper_code("transaction_type").alias("transaction_type"),
        normalize_channel("channel").alias("channel"),
        upper_code("country_code").alias("country_code"),
        F.initcap(clean_str("city")).alias("city"),
        clean_str("device_id").alias("device_id"),
        upper_code("status").alias("status"),
        "_batch_id", "_ingested_at",
    )
    df = latest(df, ["transaction_id"]).withColumn("transaction_date", F.to_date("transaction_ts"))

    # Same-day rate first; if the FX feed has a gap, fall back to the latest rate for that currency.
    day_rate = fx.select(F.col("rate_date").alias("transaction_date"), "currency", F.col("rate_to_usd").alias("_day"))
    last_rate = (
        fx.withColumn("_rn", F.row_number().over(Window.partitionBy("currency").orderBy(F.col("rate_date").desc())))
        .where("_rn = 1").select("currency", F.col("rate_to_usd").alias("_last"))
    )
    df = (
        df.join(F.broadcast(day_rate), ["transaction_date", "currency"], "left")
        .join(F.broadcast(last_rate), ["currency"], "left")
        .withColumn("fx_rate_to_usd", F.coalesce("_day", "_last"))
        .withColumn("amount_usd", F.round(F.col("amount") * F.col("fx_rate_to_usd"), 2).cast("decimal(18,2)"))
        .withColumn("signed_amount_usd",
                    F.when(F.col("transaction_type") == "REFUND", -F.col("amount_usd")).otherwise(F.col("amount_usd")))
        .drop("_day", "_last")
    )
    owners = accounts.select("account_id", "customer_id")
    return df.join(F.broadcast(owners), ["account_id"], "left")


def build_silver(spark: SparkSession, settings: Settings) -> dict[str, int]:
    accounts = build_accounts(spark, settings).cache()
    fx = build_fx_rates(spark, settings).cache()
    tables = {
        "customers": build_customers(spark, settings),
        "accounts": accounts,
        "merchants": build_merchants(spark, settings),
        "fx_rates": fx,
        "fraud_labels": build_fraud_labels(spark, settings),
        "transactions": build_transactions(spark, settings, accounts, fx),
    }
    counts = {}
    for name, df in tables.items():
        if name == "transactions":  # one file per day instead of one per task
            writer = df.repartition("transaction_date").write.mode("overwrite").partitionBy("transaction_date")
        else:
            writer = df.coalesce(1).write.mode("overwrite")
        writer.parquet(silver_path(settings, name))
        counts[name] = spark.read.parquet(silver_path(settings, name)).count()
    return counts


def read_silver(spark: SparkSession, settings: Settings, table: str) -> DataFrame:
    return spark.read.parquet(silver_path(settings, table))
