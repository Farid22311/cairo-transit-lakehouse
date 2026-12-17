"""Gold must converge no matter the order in which days are (re-)run.

Regression test: re-running an *older* day used to rebuild its affected
trip_date partitions from events landed up to that day only, overwriting
later events (completions, cancellations) with a stale "booked" state.
"""
import json

from pyspark.sql import functions as F

from ctl.jobs import gold
from ctl.jobs.common import write_partitioned
from ctl.jobs.silver import validate_events

TRIP = "T20261005R010730"


def _ev(event_id, event_type, event_ts, **kw):
    return {"event_id": event_id, "event_type": event_type, "event_ts": event_ts, "booking_id": "B1",
            "user_id": "U1", "trip_id": TRIP, "route_id": "R01", "seats": 1, "fare_egp": 75.0,
            "payment_method": "cash", **kw}


def _write_silver(spark, root, landed):
    rows = [(json.dumps(e), "f.jsonl", dt) for dt, evs in landed.items() for e in evs]
    bronze = (spark.createDataFrame(rows, "payload string, _source_file string, dt string")
              .withColumn("_ingested_at", F.to_timestamp(F.concat(F.col("dt"), F.lit(" 05:00:00")))))
    good, _, _ = validate_events(bronze)
    write_partitioned(good, f"{root}/silver/booking_events")


def _status(spark, root):
    rows = spark.read.parquet(f"{root}/gold/fact_bookings").filter("booking_id = 'B1'").collect()
    assert len(rows) == 1
    return rows[0].booking_status


def test_rerunning_an_older_day_does_not_regress_gold(spark, tmp_path, monkeypatch):
    root = tmp_path.as_posix()
    monkeypatch.setenv("LAKE_ROOT", root)
    (tmp_path / "landing" / "reference").mkdir(parents=True)
    (tmp_path / "landing" / "reference" / "stops.csv").write_text("stop_id,stop_name,area,lat,lon\nS1,A,X,30.0,31.0\n")
    (tmp_path / "landing" / "reference" / "routes.json").write_text(json.dumps(
        [{"route_id": "R01", "route_name": "A -> B", "stops": ["S1"], "base_fare_egp": 75,
          "vehicle_type": "bus", "base_minutes": 70}]))

    _write_silver(spark, root, {
        "2026-10-04": [_ev("e1", "booking_created", "2026-10-04T20:00:00+03:00")],   # booked the evening before
        "2026-10-05": [_ev("e2", "trip_completed", "2026-10-05T08:40:00+03:00")],    # completed on the day
    })

    gold.run("2026-10-04", spark)
    gold.run("2026-10-05", spark)
    assert _status(spark, root) == "completed"

    gold.run("2026-10-04", spark)  # out-of-order re-run of the older day
    assert _status(spark, root) == "completed"
