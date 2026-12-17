"""Run bronze -> silver -> gold for one day or a date range in a single Spark session.

    python -m ctl.pipeline --ds 2026-10-05
    python -m ctl.pipeline --start 2026-10-01 --end 2026-11-29     # backfill
"""
from __future__ import annotations

import argparse
import json
import time
from datetime import date, timedelta

from ctl import quality
from ctl.config import get_paths
from ctl.jobs import bronze, gold, silver
from ctl.jobs.common import spark_session


def run_day(ds: str, spark) -> dict:
    t = time.time()
    out = {"ds": ds, "bronze": bronze.run(ds, spark)}
    s = silver.run(ds, spark)
    out["silver"] = {k: v for k, v in s.items() if k != "ds"}
    # Same order as the Airflow DAG: nothing reaches gold unless the gate passes.
    if "events_in" in s and not get_paths().root.startswith("s3"):  # silver writes reports locally only
        gate = quality.evaluate(ds)
        out["quality_gate"] = {"passed": gate["passed"], "warnings": gate["warnings"]}
        if not gate["passed"]:
            print(json.dumps(out, default=str), flush=True)
            raise SystemExit(f"quality gate failed for {ds}: {json.dumps(gate['checks'])}")
    g = gold.run(ds, spark)
    out["gold"] = {"affected_trip_dates": len(g["affected_trip_dates"]), "bookings": g.get("bookings"),
                   "trips": g.get("trips")}
    out["seconds"] = round(time.time() - t, 1)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ds")
    ap.add_argument("--start")
    ap.add_argument("--end")
    a = ap.parse_args()
    days = [a.ds] if a.ds else []
    if a.start:
        d, end = date.fromisoformat(a.start), date.fromisoformat(a.end)
        while d <= end:
            days.append(d.isoformat())
            d += timedelta(days=1)
    spark = spark_session("ctl-pipeline")
    for ds in days:
        print(json.dumps(run_day(ds, spark), default=str), flush=True)


if __name__ == "__main__":
    main()
