"""Gold: star schema and fraud features, ready for the warehouse.

Tables (all Parquet under <lake>/gold/):

  dim_date, dim_customer, dim_account, dim_merchant, dim_location
  fact_transaction   one row per transaction, with behavioral features,
                     a rule-based fraud score and the confirmed fraud label

Surrogate keys are xxhash64 of the natural key, so they are stable across runs
and the warehouse can upsert without a key lookup.

The fraud score is a transparent rule set, each rule adding points (capped at
100). It is meant as the first line of a fraud program: explainable to
investigators and auditors, and a baseline any ML model has to beat. The
confirmed labels (chargebacks) sit next to it so precision and recall can be
measured in the dashboard.
"""

from __future__ import annotations

from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from finpipe.config import Settings
from finpipe.silver import read_silver

COUNTRY_NAMES = {
    "SA": "Saudi Arabia", "AE": "United Arab Emirates", "EG": "Egypt", "GB": "United Kingdom",
    "US": "United States", "NG": "Nigeria", "RU": "Russia", "BR": "Brazil", "VN": "Vietnam", "RO": "Romania",
}
WEEKEND_DAYS = ("Fri", "Sat")  # Saudi Arabia and most of the GCC


@dataclass(frozen=True)
class FraudRule:
    name: str
    points: int
    description: str
    condition: Column


def fraud_rules() -> list[FraudRule]:
    c = F.col
    return [
        FraudRule("velocity_1h", 35, "5 or more transactions on the account within one hour",
                  c("txn_count_1h") >= 5),
        FraudRule("micro_amount_burst", 30, "small amounts (< 10 USD) during a burst, typical of card testing",
                  (c("txn_count_1h") >= 5) & (c("amount_usd") < 10)),
        FraudRule("impossible_travel", 35, "country changed within 2 hours of the previous transaction",
                  c("country_changed_fast")),
        FraudRule("amount_spike", 25, "amount 4+ standard deviations above the 30 day account average",
                  (c("amount_zscore_30d") >= 4) & (c("amount_usd") >= 200)),
        FraudRule("new_device_high_value", 20, "first use of a device on an established account, 300+ USD",
                  c("is_new_device") & (c("amount_usd") >= 300)),
        FraudRule("foreign_high_value", 20, "outside the customer's home country, 500+ USD",
                  c("is_foreign") & (c("amount_usd") >= 500)),
        FraudRule("high_risk_mcc_night", 30, "gambling, crypto or money transfer merchant between 00:00 and 05:00",
                  c("is_high_risk_mcc") & c("is_night")),
        FraudRule("night_high_value", 15, "1,000+ USD between 00:00 and 05:00", c("is_night") & (c("amount_usd") >= 1000)),
    ]


def gold_path(settings: Settings, table: str) -> str:
    return settings.lake_path("gold", table)


def _key(*cols: str) -> Column:
    return F.xxhash64(*[F.col(c) for c in cols])


def build_dim_date(tx: DataFrame) -> DataFrame:
    bounds = tx.agg(F.min("transaction_date").alias("lo"), F.max("transaction_date").alias("hi"))
    days = bounds.select(F.explode(F.sequence("lo", "hi")).alias("full_date"))
    dow = F.date_format("full_date", "E")
    return days.select(
        F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
        "full_date",
        F.year("full_date").alias("year"),
        F.quarter("full_date").alias("quarter"),
        F.month("full_date").alias("month"),
        F.date_format("full_date", "MMMM").alias("month_name"),
        F.dayofmonth("full_date").alias("day_of_month"),
        F.weekday("full_date").alias("day_of_week"),  # 0 = Monday
        F.date_format("full_date", "EEEE").alias("day_name"),
        dow.isin(*WEEKEND_DAYS).alias("is_weekend"),
    )


def build_dim_customer(customers: DataFrame) -> DataFrame:
    return customers.select(
        _key("customer_id").alias("customer_key"), "customer_id", "full_name", "email_masked", "age_band",
        "country_code", "city", "segment", "kyc_risk_rating", "customer_since",
    )


def build_dim_account(accounts: DataFrame) -> DataFrame:
    return accounts.select(
        _key("account_id").alias("account_key"), "account_id", _key("customer_id").alias("customer_key"),
        "account_type", "account_status", "opened_date",
    )


def build_dim_merchant(merchants: DataFrame) -> DataFrame:
    return merchants.select(
        _key("merchant_id").alias("merchant_key"), "merchant_id", "merchant_name", "mcc", "category",
        "is_high_risk_mcc", "country_code", "city",
    )


def build_dim_location(tx: DataFrame) -> DataFrame:
    names = F.create_map(*[F.lit(x) for kv in COUNTRY_NAMES.items() for x in kv])
    return (
        tx.select("country_code", "city").where("country_code IS NOT NULL").distinct()
        .select(
            _key("country_code", "city").alias("location_key"), "country_code",
            F.coalesce(names[F.col("country_code")], F.col("country_code")).alias("country_name"),
            F.coalesce("city", F.lit("Unknown")).alias("city"),
        )
    )


def add_features(tx: DataFrame, customers: DataFrame, merchants: DataFrame) -> DataFrame:
    """Behavioral features per transaction, computed over the account's history."""
    df = (
        tx.join(F.broadcast(customers.select("customer_id", F.col("country_code").alias("home_country"))),
                "customer_id", "left")
        .join(F.broadcast(merchants.select("merchant_id", "is_high_risk_mcc")), "merchant_id", "left")
        .withColumn("_ts", F.col("transaction_ts").cast("long"))
    )
    by_time = Window.partitionBy("account_id").orderBy("_ts")
    hour = Window.partitionBy("account_id").orderBy("_ts").rangeBetween(-3600, 0)
    day = Window.partitionBy("account_id").orderBy("_ts").rangeBetween(-86400, 0)
    history = Window.partitionBy("account_id").orderBy("_ts").rangeBetween(-30 * 86400, -1)
    device_seq = Window.partitionBy("account_id", "device_id").orderBy("_ts")

    prev_ts = F.lag("_ts").over(by_time)
    prev_country = F.lag("country_code").over(by_time)
    mean_30d, std_30d, n_30d = (F.avg("amount_usd").over(history), F.stddev("amount_usd").over(history),
                                F.count("amount_usd").over(history))
    return (
        df.withColumn("hour_of_day", F.hour("transaction_ts"))
        .withColumn("txn_count_1h", F.count(F.lit(1)).over(hour))
        .withColumn("amount_usd_24h", F.sum("amount_usd").over(day).cast("decimal(18,2)"))
        .withColumn("minutes_since_prev_txn", F.round((F.col("_ts") - prev_ts) / 60, 1))
        .withColumn("country_changed_fast",
                    F.coalesce((prev_country != F.col("country_code")) & (F.col("minutes_since_prev_txn") <= 120),
                               F.lit(False)))
        .withColumn("amount_zscore_30d",
                    F.when((n_30d >= 5) & (std_30d > 0),
                           F.round((F.col("amount_usd") - mean_30d) / std_30d, 2)))
        .withColumn("is_new_device",
                    F.col("device_id").isNotNull()
                    & (F.row_number().over(device_seq) == 1)
                    & (F.row_number().over(by_time) > 5))
        .withColumn("is_foreign", F.coalesce(F.col("country_code") != F.col("home_country"), F.lit(False)))
        .withColumn("is_night", F.col("hour_of_day") < 5)  # shortcut: UTC hour, not the customer's local time
        .withColumn("is_high_risk_mcc", F.coalesce("is_high_risk_mcc", F.lit(False)))
        .drop("_ts", "home_country")
    )


def score(df: DataFrame, threshold: int) -> DataFrame:
    rules = fraud_rules()
    points = sum(F.when(r.condition, F.lit(r.points)).otherwise(F.lit(0)) for r in rules)
    hits = F.concat_ws(",", F.array_compact(F.array(*[F.when(r.condition, F.lit(r.name)) for r in rules])))
    return (
        df.withColumn("fraud_score", F.least(F.lit(100), points).cast("int"))
        .withColumn("triggered_rules", F.when(hits != "", hits))
        .withColumn("risk_band", F.when(F.col("fraud_score") >= 70, "HIGH")
                    .when(F.col("fraud_score") >= 40, "MEDIUM").otherwise("LOW"))
        .withColumn("is_flagged", F.col("fraud_score") >= threshold)
    )


def build_fact(tx: DataFrame, customers: DataFrame, merchants: DataFrame, labels: DataFrame,
               threshold: int) -> DataFrame:
    df = score(add_features(tx, customers, merchants), threshold)
    df = df.join(labels.select("transaction_id", "fraud_type", F.col("reported_at").alias("fraud_reported_at")),
                 "transaction_id", "left")
    return df.select(
        "transaction_id",
        F.date_format("transaction_date", "yyyyMMdd").cast("int").alias("date_key"),
        F.when(F.col("customer_id").isNotNull(), _key("customer_id")).alias("customer_key"),
        _key("account_id").alias("account_key"),
        _key("merchant_id").alias("merchant_key"),
        F.when(F.col("country_code").isNotNull(), _key("country_code", "city")).alias("location_key"),
        "transaction_ts", "hour_of_day", "transaction_type", "channel", "status", "currency", "amount",
        "fx_rate_to_usd", "amount_usd", "signed_amount_usd", "device_id",
        "txn_count_1h", "amount_usd_24h", "minutes_since_prev_txn", "amount_zscore_30d",
        "country_changed_fast", "is_new_device", "is_foreign", "is_night", "is_high_risk_mcc",
        "fraud_score", "risk_band", "is_flagged", "triggered_rules",
        F.col("fraud_type").isNotNull().alias("is_confirmed_fraud"), "fraud_type", "fraud_reported_at",
        F.col("_batch_id").alias("batch_id"),
    )


def with_unknown_member(dim: DataFrame, key: str) -> DataFrame:
    """Append the Kimball 'unknown' row (key -1) that orphan facts point to."""
    row = {f.name: (-1 if f.name.endswith("_key") else "Unknown" if f.dataType.simpleString() == "string" else None)
           for f in dim.schema.fields}
    return dim.unionByName(dim.sparkSession.createDataFrame([row], dim.schema))


def resolve_keys(fact: DataFrame, dims: dict[str, DataFrame]) -> DataFrame:
    """Point fact keys with no matching dimension row at the unknown member."""
    for key, dim in dims.items():
        known = dim.select(F.col(key).alias("_known")).distinct()
        fact = (
            fact.join(F.broadcast(known), fact[key] == F.col("_known"), "left")
            .withColumn(key, F.coalesce(F.col("_known"), F.lit(-1).cast("long")))
            .drop("_known")
        )
    return fact


GOLD_TABLES = ("dim_date", "dim_customer", "dim_account", "dim_merchant", "dim_location", "fact_transaction")


def build_gold(spark: SparkSession, settings: Settings) -> dict[str, int]:
    tx = read_silver(spark, settings, "transactions").cache()
    customers = read_silver(spark, settings, "customers")
    merchants = read_silver(spark, settings, "merchants")
    dims = {
        "customer_key": with_unknown_member(build_dim_customer(customers), "customer_key"),
        "account_key": with_unknown_member(build_dim_account(read_silver(spark, settings, "accounts")), "account_key"),
        "merchant_key": with_unknown_member(build_dim_merchant(merchants), "merchant_key"),
        "location_key": with_unknown_member(build_dim_location(tx), "location_key"),
    }
    fact = build_fact(tx, customers, merchants, read_silver(spark, settings, "fraud_labels"),
                      settings.fraud_score_threshold)
    tables = {
        "dim_date": build_dim_date(tx),
        "dim_customer": dims["customer_key"],
        "dim_account": dims["account_key"],
        "dim_merchant": dims["merchant_key"],
        "dim_location": dims["location_key"],
        "fact_transaction": resolve_keys(fact, dims),
    }
    counts = {}
    for name, df in tables.items():
        df.write.mode("overwrite").parquet(gold_path(settings, name))
        counts[name] = spark.read.parquet(gold_path(settings, name)).count()
    return counts


def read_gold(spark: SparkSession, settings: Settings, table: str) -> DataFrame:
    return spark.read.parquet(gold_path(settings, table))
