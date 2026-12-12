import json
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F

from ctl.jobs.common import parse_ts
from ctl.jobs.gold import build_booking_state, build_trip_performance
from ctl.jobs.silver import validate_events

CAIRO = ZoneInfo("Africa/Cairo")


def _bronze(spark, events, ingested="2026-10-05 05:00:00"):
    rows = [(json.dumps(e) if isinstance(e, dict) else e, f"file_{i % 2}.jsonl") for i, e in enumerate(events)]
    return (spark.createDataFrame(rows, "payload string, _source_file string")
            .withColumn("_ingested_at", F.to_timestamp(F.lit(ingested)))
            .withColumn("dt", F.lit("2026-10-05")))


def _ev(**kw):
    base = {"event_id": "e1", "event_type": "booking_created", "event_ts": "2026-10-05T07:00:00+03:00",
            "booking_id": "B1", "user_id": "U1", "trip_id": "T20261005R010730", "route_id": "R01",
            "seats": 1, "fare_egp": 75.0, "payment_method": "cash"}
    base.update(kw)
    return base


def test_parse_ts_handles_all_formats_and_egypt_dst(spark):
    df = spark.createDataFrame([("2026-10-05T07:00:00+03:00",), ("2026-10-05T04:00:00Z",),
                                ("2026-10-05 07:00:00",), ("2026-11-05 07:00:00",), ("garbage",)], "s string")
    # Render inside Spark (session TZ = Africa/Cairo). collect() would convert to the
    # *machine's* local zone, which differs between a laptop and a UTC CI runner.
    parsed = df.select(parse_ts(F.col("s")).alias("t"))
    local = [r.v for r in parsed.select(F.date_format("t", "yyyy-MM-dd HH:mm XXX").alias("v")).collect()]
    utc = [r.v for r in parsed.select(F.date_format(F.to_utc_timestamp("t", "Africa/Cairo"), "HH:mm").alias("v")).collect()]
    assert local[:3] == ["2026-10-05 07:00 +03:00"] * 3          # summer time: UTC+3
    assert local[3] == "2026-11-05 07:00 +02:00"                 # after the 30 Oct switch: UTC+2
    assert utc == ["04:00", "04:00", "04:00", "05:00", None]
    assert local[4] is None


def test_validate_events_quarantines_and_dedupes(spark):
    events = [
        _ev(),
        _ev(),                                           # duplicate delivery
        _ev(event_id="e2", user_id=None),                # missing key
        _ev(event_id="e3", fare_egp=-10),                # impossible fare
        _ev(event_id="e4", event_ts="not a date"),       # bad timestamp
        _ev(event_id="e5", event_type="teleported"),     # unknown type
        "{this is not json",                             # malformed payload
        _ev(event_id="e6", experiment_bucket="pricing_a"),  # schema drift (valid row)
    ]
    good, bad, drift = validate_events(_bronze(spark, events))
    assert sorted(r.event_id for r in good.collect()) == ["e1", "e6"]
    reasons = sorted(r._dq_reason for r in bad.collect())
    assert reasons == ["malformed_or_missing_event_id", "missing_user_id", "negative_fare",
                       "unknown_event_type", "unparseable_timestamp"]
    assert drift == ["experiment_bucket"]
    assert good.filter("event_id = 'e1'").first().trip_date.isoformat() == "2026-10-05"


def _silver_events(spark, events):
    good, _, _ = validate_events(_bronze(spark, events))
    return good


def test_booking_state_status_priority_and_cross_day_duplicates(spark):
    events = [
        _ev(event_id="a1", booking_id="B1"),
        _ev(event_id="a2", booking_id="B1", event_type="trip_completed", event_ts="2026-10-05T08:15:00+03:00"),
        _ev(event_id="a3", booking_id="B1", event_type="rating_submitted", rating=5, event_ts="2026-10-05T09:00:00+03:00"),
        _ev(event_id="b1", booking_id="B2", user_id="U2"),
        _ev(event_id="b2", booking_id="B2", user_id="U2", event_type="booking_cancelled", cancel_reason="price"),
        _ev(event_id="c1", booking_id="B3", user_id="U3"),
        _ev(event_id="c2", booking_id="B3", user_id="U3", event_type="no_show"),
    ]
    ev = _silver_events(spark, events)
    ev = ev.unionByName(ev.filter("event_id = 'a2'"))  # same event re-delivered on another day
    state = {r.booking_id: r for r in build_booking_state(ev).collect()}
    assert state["B1"].booking_status == "completed" and state["B1"].rating == 5 and state["B1"].is_revenue
    assert state["B2"].booking_status == "cancelled" and state["B2"].cancel_reason == "price" and not state["B2"].is_revenue
    assert state["B3"].booking_status == "no_show" and state["B3"].is_revenue  # no-shows are still charged


def test_trip_performance_on_time_and_load_factor(spark):
    trips = spark.createDataFrame(
        [("T1", "R01", "bus", "D1", datetime(2026, 11, 5, 7, 30), datetime(2026, 11, 5, 8, 40), 28, "2026-11-05"),
         ("T2", "R01", "bus", "D2", datetime(2026, 11, 5, 8, 0), datetime(2026, 11, 5, 9, 10), 28, "2026-11-05")],
        "trip_id string, route_id string, vehicle_type string, driver_id string, scheduled_departure timestamp, "
        "scheduled_arrival timestamp, seat_capacity int, dt string").withColumn("trip_date", F.to_date("scheduled_departure"))
    stops = spark.createDataFrame(
        [("T1", "S1", 1, datetime(2026, 11, 5, 7, 31)), ("T1", "S2", 2, datetime(2026, 11, 5, 8, 43)),
         ("T2", "S1", 1, datetime(2026, 11, 5, 8, 5)), ("T2", "S2", 2, datetime(2026, 11, 5, 9, 30))],
        "trip_id string, stop_id string, stop_sequence int, arrival_ts timestamp")
    bookings = spark.createDataFrame(
        [("T1", 2, "completed", True, Decimal("150.00"), 4), ("T1", 1, "cancelled", False, Decimal("75.00"), None),
         ("T2", 1, "completed", True, Decimal("75.00"), None)],
        "trip_id string, seats int, booking_status string, is_revenue boolean, fare_egp decimal(10,2), rating int")
    perf = {r.trip_id: r for r in build_trip_performance(trips, stops, bookings).collect()}
    assert perf["T1"].arrival_delay_min == 3.0 and perf["T1"].is_on_time is True
    assert perf["T2"].arrival_delay_min == 20.0 and perf["T2"].is_on_time is False
    assert perf["T1"].seats_booked == 2 and abs(perf["T1"].load_factor - 2 / 28) < 1e-4
    assert perf["T1"].revenue_egp == Decimal("150.00") and perf["T1"].cancellations == 1
