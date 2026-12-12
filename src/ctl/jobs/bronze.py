"""Landing -> Bronze.

Bronze is an immutable, replayable copy of exactly what arrived, in Parquet,
with audit columns. No parsing decisions are made here: booking events are kept
as the raw JSON string so a parsing bug in silver can always be fixed and
replayed without re-requesting data from upstream.

    python -m ctl.jobs.bronze --ds 2026-10-05
"""
from __future__ import annotations

import argparse

from pyspark.sql import functions as F

from ctl.config import get_paths
from ctl.jobs.common import path_exists, spark_session, with_audit, write_partitioned

CSV_SOURCES = ["trips", "stop_events", "users"]


def run(ds: str, spark=None) -> dict[str, int]:
    spark = spark or spark_session(f"bronze-{ds}")
    p = get_paths()
    counts: dict[str, int] = {}

    src = f"{p.landing}/booking_events/dt={ds}"
    if path_exists(spark, src):
        raw = spark.read.text(src).withColumnRenamed("value", "payload").filter(F.length("payload") > 0)
        df = with_audit(raw, ds).cache()
        write_partitioned(df, f"{p.bronze}/booking_events")
        counts["booking_events"] = df.count()

    for name in CSV_SOURCES:
        src = f"{p.landing}/{name}/dt={ds}"
        if not path_exists(spark, src):
            continue
        df = with_audit(spark.read.option("header", True).option("inferSchema", False).csv(src), ds).cache()
        write_partitioned(df, f"{p.bronze}/{name}")  # an empty day (Fri/Sat) writes no partition
        counts[name] = df.count()

    return counts


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ds", required=True)
    print(run(ap.parse_args().ds))


if __name__ == "__main__":
    main()
