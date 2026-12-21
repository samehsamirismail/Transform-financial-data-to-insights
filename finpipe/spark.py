"""SparkSession factory shared by every stage."""

from __future__ import annotations

from pyspark.sql import SparkSession

from finpipe.config import Settings

# Versions must match the Hadoop client bundled with PySpark 4.x (Hadoop 3.5.0).
HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.5.0"
POSTGRES_JDBC = "org.postgresql:postgresql:42.7.13"


def build_spark(settings: Settings, app_name: str = "finpipe") -> SparkSession:
    packages = [POSTGRES_JDBC]
    if settings.lake_is_s3:
        packages.append(HADOOP_AWS)

    builder = (
        SparkSession.builder.appName(app_name)
        .master(settings.spark_master)
        .config("spark.jars.packages", ",".join(packages))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(settings.spark_shuffle_partitions))
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.showConsoleProgress", "false")
    )
    if settings.lake_is_s3:
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", settings.s3_endpoint)
            .config("spark.hadoop.fs.s3a.access.key", settings.s3_access_key)
            .config("spark.hadoop.fs.s3a.secret.key", settings.s3_secret_key)
            .config("spark.hadoop.fs.s3a.endpoint.region", settings.s3_region)
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(settings.s3_endpoint.startswith("https")).lower())
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
