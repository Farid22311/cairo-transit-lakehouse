"""Bronze -> Silver: typed, validated, de-duplicated, conformed.

Rules for booking events:
  * payload must be valid JSON matching the contract  -> else quarantine
  * event_id, booking_id, trip_id, user_id present    -> else quarantine
  * event_type in the known set                       -> else quarantine
  * event_ts parses (3 upstream formats, Cairo DST)   -> else quarantine
  * fare_egp >= 0 on booking_created                  -> else quarantine
  * duplicates (at-least-once delivery) dropped by event_id within the batch;
    cross-day duplicates are removed again in gold.
  * unknown JSON keys are reported as schema drift (not dropped silently).

Quarantined rows keep the raw payload plus a reason so they can be replayed.

    python -m ctl.jobs.silver --ds 2026-10-05
"""
from __future__ import annotations

import argparse
import json
import os

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from ctl.config import get_paths
from ctl.jobs.common import parse_ts, path_exists, spark_session, write_partitioned

EVENT_TYPES = ["booking_created", "booking_cancelled", "trip_completed", "no_show", "rating_submitted"]

EVENT_SCHEMA = T.StructType([
    T.StructField("event_id", T.StringType()),
    T.StructField("event_type", T.StringType()),
    T.StructField("event_ts", T.StringType()),
    T.StructField("booking_id", T.StringType()),
    T.StructField("user_id", T.StringType()),
    T.StructField("trip_id", T.StringType()),
    T.StructField("route_id", T.StringType()),
    T.StructField("pickup_stop_id", T.StringType()),
    T.StructField("dropoff_stop_id", T.StringType()),
    T.StructField("seats", T.IntegerType()),
    T.StructField("fare_egp", T.DecimalType(10, 2)),
    T.StructField("payment_method", T.StringType()),
    T.StructField("promo_code", T.StringType()),
    T.StructField("cancel_reason", T.StringType()),
    T.StructField("rating", T.IntegerType()),
    # added in app v5 (schema evolution: nullable, absent in older payloads)
    T.StructField("app_version", T.StringType()),
    T.StructField("device_os", T.StringType()),
])
KNOWN_KEYS = {f.name for f in EVENT_SCHEMA.fields}


def trip_date_from_id(col) -> F.Column:
    # T20261005R010730 -> 2026-10-05
    return F.to_date(F.substring(col, 2, 8), "yyyyMMdd")


def validate_events(bronze: DataFrame) -> tuple[DataFrame, DataFrame, list[str]]:
    parsed = bronze.withColumn("e", F.from_json("payload", EVENT_SCHEMA, {"mode": "PERMISSIVE"}))
    keys = (bronze.select(F.explode(F.json_object_keys("payload")).alias("k")).distinct()
            .collect())
    drift = sorted({r.k for r in keys} - KNOWN_KEYS)

    df = parsed.select("payload", "_source_file", "_ingested_at", "dt", "e.*")
    df = df.withColumn("event_ts_parsed", parse_ts(F.col("event_ts")))

    reason = (
        F.when(F.col("event_id").isNull(), "malformed_or_missing_event_id")
        .when(F.col("booking_id").isNull() | F.col("trip_id").isNull(), "missing_booking_or_trip")
        .when(F.col("user_id").isNull(), "missing_user_id")
        .when(~F.col("event_type").isin(EVENT_TYPES), "unknown_event_type")
        .when(F.col("event_ts_parsed").isNull(), "unparseable_timestamp")
        .when((F.col("event_type") == "booking_created") & (F.col("fare_egp") < 0), "negative_fare")
        .when((F.col("event_type") == "rating_submitted") & ~F.col("rating").between(1, 5), "rating_out_of_range")
    )
    df = df.withColumn("_dq_reason", reason)

    bad = df.filter(F.col("_dq_reason").isNotNull()).select(
        F.lit("booking_events").alias("source"), "payload", "_dq_reason", "_source_file", "_ingested_at", "dt")

    good = df.filter(F.col("_dq_reason").isNull())
    w = Window.partitionBy("event_id").orderBy(F.col("_ingested_at"), F.col("_source_file"))
    good = (good.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1")
            .select(
                "event_id", "event_type",
                F.col("event_ts_parsed").alias("event_ts"),
                F.to_date("event_ts_parsed").alias("event_date"),
                "booking_id", "user_id", "trip_id",
                trip_date_from_id(F.col("trip_id")).alias("trip_date"),
                "route_id", "pickup_stop_id", "dropoff_stop_id", "seats", "fare_egp",
                "payment_method", "promo_code", "cancel_reason", "rating", "app_version", "device_os",
                "_ingested_at", "dt",
            ))
    return good, bad, drift


def run(ds: str, spark=None) -> dict:
    spark = spark or spark_session(f"silver-{ds}")
    p = get_paths()
    stats: dict = {"ds": ds}

    src = f"{p.bronze}/booking_events/dt={ds}"
    if path_exists(spark, src):
        bronze = spark.read.parquet(src).withColumn("dt", F.lit(ds))
        good, bad, drift = validate_events(bronze)
        good.cache()
        bad.cache()
        write_partitioned(good, f"{p.silver}/booking_events")
        write_partitioned(bad, f"{p.quarantine}/booking_events")
        stats.update(
            events_in=bronze.count(),
            events_valid=good.count(),
            events_quarantined=bad.count(),
            quarantine_reasons={r["_dq_reason"]: r["count"] for r in bad.groupBy("_dq_reason").count().collect()},
            schema_drift_new_fields=drift,
        )
        stats["events_duplicates_dropped"] = stats["events_in"] - stats["events_valid"] - stats["events_quarantined"]

    src = f"{p.bronze}/trips/dt={ds}"
    if path_exists(spark, src):
        trips = (spark.read.parquet(src)
                 .select("trip_id", "route_id", "vehicle_type", "driver_id",
                         parse_ts(F.col("scheduled_departure")).alias("scheduled_departure"),
                         parse_ts(F.col("scheduled_arrival")).alias("scheduled_arrival"),
                         F.col("seat_capacity").try_cast("int").alias("seat_capacity"))
                 .withColumn("trip_date", F.to_date("scheduled_departure"))
                 .dropDuplicates(["trip_id"])
                 .withColumn("dt", F.lit(ds)))
        write_partitioned(trips, f"{p.silver}/trips")
        stats["trips"] = trips.count()

    src = f"{p.bronze}/stop_events/dt={ds}"
    if path_exists(spark, src):
        se = (spark.read.parquet(src)
              .select("trip_id", "stop_id", F.col("stop_sequence").try_cast("int").alias("stop_sequence"),
                      parse_ts(F.col("arrival_ts")).alias("arrival_ts"), "driver_app")
              .filter(F.col("arrival_ts").isNotNull())
              .dropDuplicates(["trip_id", "stop_sequence"])
              .withColumn("dt", F.lit(ds)))
        write_partitioned(se, f"{p.silver}/stop_events")
        stats["stop_events"] = se.count()

    src = f"{p.bronze}/users/dt={ds}"
    if path_exists(spark, src):
        users = (spark.read.parquet(src)
                 .select("user_id", F.initcap(F.trim("full_name")).alias("full_name"), "phone_hash",
                         F.trim("home_area").alias("home_area"), F.lower("tier").alias("tier"),
                         F.nullif(F.trim("corporate_account"), F.lit("")).alias("corporate_account"),
                         F.to_date("signup_date").alias("signup_date"),
                         parse_ts(F.col("updated_at")).alias("updated_at"))
                 .dropDuplicates(["user_id"])
                 .withColumn("dt", F.lit(ds)))
        write_partitioned(users, f"{p.silver}/users")
        stats["users"] = users.count()

    if not p.root.startswith("s3"):  # on AWS the report goes to CloudWatch logs instead
        os.makedirs(f"{p.reports}/silver", exist_ok=True)
        with open(f"{p.reports}/silver/{ds}.json", "w") as f:
            json.dump(stats, f, indent=2, default=str)
    return stats


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ds", required=True)
    print(json.dumps(run(ap.parse_args().ds), indent=2, default=str))


if __name__ == "__main__":
    main()
