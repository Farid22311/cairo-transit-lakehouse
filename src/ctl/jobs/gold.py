"""Silver -> Gold: analytics-ready facts and dimensions.

Incremental strategy ("affected partitions"):
  A booking's events arrive over several days (booked up to 48h before the
  trip, completed/rated on the day, plus late deliveries the day after). So a
  run for `ds` cannot just append. Instead it:
    1. finds every trip_date touched by events that landed on `ds`;
    2. re-reads ALL silver events that could belong to those trip_dates
       (every landing day from min(trip_date) - 3d onwards, not just up to `ds`);
    3. rebuilds the booking state + trip KPIs for exactly those trip_dates and
       overwrites only those partitions (dynamic partition overwrite).
  Result: re-runs and out-of-order backfills converge to the same answer.
  (Capping the window at `ds` would let a re-run of an old day overwrite a
  partition with an older, partial view of it. tests/test_gold_idempotency.py
  guards against that.)

    python -m ctl.jobs.gold --ds 2026-10-05
"""
from __future__ import annotations

import argparse
import json
from datetime import timedelta

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from ctl.config import get_paths
from ctl.jobs.common import path_exists, spark_session

ON_TIME_THRESHOLD_MIN = 5
LANDING_LOOKBACK_DAYS = 3


def build_booking_state(events: DataFrame) -> DataFrame:
    """One row per booking with its final status (event-sourcing fold)."""
    w_dedup = Window.partitionBy("event_id").orderBy("_ingested_at")
    ev = events.withColumn("_rn", F.row_number().over(w_dedup)).filter("_rn = 1").drop("_rn")

    created = (ev.filter(F.col("event_type") == "booking_created")
               .withColumn("_r", F.row_number().over(Window.partitionBy("booking_id").orderBy("event_ts")))
               .filter("_r = 1")
               .select("booking_id", "user_id", "trip_id", "trip_date", "route_id", "pickup_stop_id",
                       "dropoff_stop_id", "seats", "fare_egp", "payment_method", "promo_code",
                       "app_version", "device_os", F.col("event_ts").alias("booked_at")))

    agg = ev.groupBy("booking_id").agg(
        F.max(F.when(F.col("event_type") == "booking_cancelled", 1).otherwise(0)).alias("_cancelled"),
        F.max(F.when(F.col("event_type") == "no_show", 1).otherwise(0)).alias("_no_show"),
        F.max(F.when(F.col("event_type") == "trip_completed", 1).otherwise(0)).alias("_completed"),
        F.max_by(F.when(F.col("event_type") == "booking_cancelled", F.col("cancel_reason")),
                 F.when(F.col("event_type") == "booking_cancelled", F.col("event_ts"))).alias("cancel_reason"),
        F.max(F.when(F.col("event_type") == "booking_cancelled", F.col("event_ts"))).alias("cancelled_at"),
        F.max(F.when(F.col("event_type") == "trip_completed", F.col("event_ts"))).alias("completed_at"),
        F.max_by(F.when(F.col("event_type") == "rating_submitted", F.col("rating")),
                 F.when(F.col("event_type") == "rating_submitted", F.col("event_ts"))).alias("rating"),
    )

    status = (F.when(F.col("_cancelled") == 1, "cancelled")
              .when(F.col("_no_show") == 1, "no_show")
              .when(F.col("_completed") == 1, "completed")
              .otherwise("booked"))

    return (created.join(agg, "booking_id", "left")
            .withColumn("booking_status", status)
            .withColumn("is_revenue", F.col("booking_status").isin("completed", "no_show"))
            .drop("_cancelled", "_no_show", "_completed"))


def build_trip_performance(trips: DataFrame, stop_events: DataFrame, bookings: DataFrame) -> DataFrame:
    w = Window.partitionBy("trip_id")
    se = (stop_events
          .withColumn("_first", F.col("stop_sequence") == F.min("stop_sequence").over(w))
          .withColumn("_last", F.col("stop_sequence") == F.max("stop_sequence").over(w))
          .groupBy("trip_id").agg(
              F.max(F.when(F.col("_first"), F.col("arrival_ts"))).alias("actual_departure"),
              F.max(F.when(F.col("_last"), F.col("arrival_ts"))).alias("actual_arrival"),
              F.count("*").alias("stops_reported")))

    b = bookings.groupBy("trip_id").agg(
        F.count("*").alias("bookings"),
        F.sum(F.when(F.col("booking_status") != "cancelled", F.col("seats")).otherwise(0)).alias("seats_booked"),
        F.sum(F.when(F.col("booking_status") == "completed", F.col("seats")).otherwise(0)).alias("seats_completed"),
        F.sum(F.when(F.col("booking_status") == "cancelled", 1).otherwise(0)).alias("cancellations"),
        F.sum(F.when(F.col("booking_status") == "no_show", 1).otherwise(0)).alias("no_shows"),
        F.sum(F.when(F.col("is_revenue"), F.col("fare_egp")).otherwise(0)).cast("decimal(12,2)").alias("revenue_egp"),
        F.avg("rating").alias("avg_rating"),
        F.count("rating").alias("ratings"),
    )

    delay = lambda a, s: (F.unix_timestamp(a) - F.unix_timestamp(s)) / 60.0  # noqa: E731
    return (trips.drop("dt").join(se, "trip_id", "left").join(b, "trip_id", "left")
            .fillna(0, ["bookings", "seats_booked", "seats_completed", "cancellations", "no_shows", "ratings"])
            .withColumn("trip_status", F.when(F.col("actual_departure").isNull(), "cancelled_by_operator")
                        .otherwise("operated"))
            .withColumn("departure_delay_min", F.round(delay(F.col("actual_departure"), F.col("scheduled_departure")), 1))
            .withColumn("arrival_delay_min", F.round(delay(F.col("actual_arrival"), F.col("scheduled_arrival")), 1))
            .withColumn("is_on_time", F.when(F.col("trip_status") == "operated",
                                             F.col("arrival_delay_min") <= ON_TIME_THRESHOLD_MIN))
            .withColumn("load_factor", F.round(F.col("seats_booked") / F.col("seat_capacity"), 4))
            .withColumn("departure_hour", F.hour("scheduled_departure"))
            .withColumn("is_peak", F.date_format("scheduled_departure", "HH:mm").isin("07:30", "08:00", "17:00", "17:30")))


def write_dims(spark, p):
    stops = spark.read.option("header", True).csv(f"{p.landing}/reference/stops.csv") \
        .withColumn("lat", F.col("lat").cast("double")).withColumn("lon", F.col("lon").cast("double"))
    stops.write.mode("overwrite").parquet(f"{p.gold}/dim_stops")
    routes = spark.read.option("multiLine", True).json(f"{p.landing}/reference/routes.json") \
        .withColumn("n_stops", F.size("stops")) \
        .withColumn("origin_stop_id", F.element_at("stops", 1)) \
        .withColumn("destination_stop_id", F.element_at("stops", -1)) \
        .withColumn("stops", F.concat_ws(",", "stops"))
    routes.write.mode("overwrite").parquet(f"{p.gold}/dim_routes")


def run(ds: str, spark=None) -> dict:
    spark = spark or spark_session(f"gold-{ds}")
    p = get_paths()
    write_dims(spark, p)

    src = f"{p.silver}/booking_events/dt={ds}"
    if not path_exists(spark, src):
        return {"ds": ds, "affected_trip_dates": []}

    affected = sorted(r.trip_date for r in spark.read.parquet(src).select("trip_date").distinct().collect())
    # Trips scheduled after `ds` are still taking bookings; they will be rebuilt by later runs too,
    # but writing them now gives forward-looking "booked seats" visibility.
    # No upper bound on the landing day: a re-run of an old `ds` must still see the
    # events that landed after it, or it would overwrite the partition with stale state.
    lo = (min(affected) - timedelta(days=LANDING_LOOKBACK_DAYS)).isoformat()
    events = (spark.read.parquet(f"{p.silver}/booking_events")
              .filter(F.col("dt") >= lo)
              .filter(F.col("trip_date").isin(affected)))

    bookings = build_booking_state(events).cache()

    trip_dirs = [f"{p.silver}/trips/dt={d}" for d in affected if path_exists(spark, f"{p.silver}/trips/dt={d}")]
    se_dirs = [f"{p.silver}/stop_events/dt={d}" for d in affected
               if path_exists(spark, f"{p.silver}/stop_events/dt={d}")]

    bookings.write.mode("overwrite").partitionBy("trip_date").parquet(f"{p.gold}/fact_bookings")

    out = {"ds": ds, "affected_trip_dates": [d.isoformat() for d in affected], "bookings": bookings.count()}
    if trip_dirs:
        trips = spark.read.parquet(*trip_dirs)
        stop_events = spark.read.parquet(*se_dirs) if se_dirs else spark.createDataFrame(
            [], "trip_id string, stop_id string, stop_sequence int, arrival_ts timestamp, driver_app string, dt string")
        perf = build_trip_performance(trips, stop_events, bookings)
        perf.write.mode("overwrite").partitionBy("trip_date").parquet(f"{p.gold}/fact_trip_performance")
        out["trips"] = perf.count()
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ds", required=True)
    print(json.dumps(run(ap.parse_args().ds), indent=2, default=str))


if __name__ == "__main__":
    main()
