"""Bronze: the validated raw batch, stored as Parquet with lineage columns.

Bronze keeps every row of a batch that passed the gate, rejected rows
included, as strings exactly as received. dq_passed / dq_failed_rules say which
rows silver may use; rejected rows stay queryable as the quarantine.

Layout: <lake>/bronze/<dataset>/_batch_id=<id>/part-*.parquet
Re-running a batch overwrites only that batch's partition.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from finpipe.config import Settings


def bronze_path(settings: Settings, dataset: str) -> str:
    return settings.lake_path("bronze", dataset)


def write_bronze(settings: Settings, batch_id: str, annotated: dict[str, DataFrame]) -> dict[str, int]:
    counts = {}
    for dataset, df in annotated.items():
        out = (
            df.withColumnRenamed("source_file", "_source_file")
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_batch_id", F.lit(batch_id))
        )
        out.write.mode("overwrite").partitionBy("_batch_id").parquet(bronze_path(settings, dataset))
        counts[dataset] = df.count()
    return counts


def read_bronze(spark: SparkSession, settings: Settings, dataset: str, passed_only: bool = True) -> DataFrame:
    df = spark.read.parquet(bronze_path(settings, dataset))
    return df.where("dq_passed") if passed_only else df
