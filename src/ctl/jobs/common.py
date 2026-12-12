from __future__ import annotations

import os

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from ctl.config import TZ


def spark_session(app: str) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.sql.session.timeZone", TZ)
        # Only overwrite the partitions this run produces -> idempotent re-runs/backfills.
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # Write UTC-normalised INT64 timestamps that DuckDB/Athena/Trino read natively.
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "8"))
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def parse_ts(col: Column) -> Column:
    """Upstream apps send three formats. `XXX` accepts both +03:00 and Z;
    naive strings are interpreted in Africa/Cairo (session TZ), DST included."""
    return F.coalesce(
        F.try_to_timestamp(col, F.lit("yyyy-MM-dd'T'HH:mm:ssXXX")),
        F.try_to_timestamp(col, F.lit("yyyy-MM-dd HH:mm:ss")),
    )


def with_audit(df: DataFrame, ds: str) -> DataFrame:
    return (
        df.withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("dt", F.lit(ds))
    )


def write_partitioned(df: DataFrame, path: str, partition_col: str = "dt") -> None:
    df.write.mode("overwrite").partitionBy(partition_col).parquet(path)


def path_exists(spark: SparkSession, path: str) -> bool:
    jvm = spark._jvm
    hpath = jvm.org.apache.hadoop.fs.Path(path)
    fs = hpath.getFileSystem(spark._jsc.hadoopConfiguration())
    return fs.exists(hpath)
