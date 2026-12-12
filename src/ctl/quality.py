"""Quality gate between silver and gold/dbt.

Fails the run (exit 1) when the day's data is not trustworthy enough to publish:
  * quarantine rate above threshold  (upstream bug -> stop, don't publish garbage)
  * duplicate rate above threshold   (delivery storm)
  * volume anomaly: events far from the trailing 7-workday median
Schema drift (unknown fields) is a *warning*: logged and surfaced, never silently dropped.

    python -m ctl.quality --ds 2026-10-05
"""
from __future__ import annotations

import argparse
import glob
import json
import statistics
import sys

from ctl.config import get_paths

MAX_QUARANTINE_RATE = 0.02
MAX_DUPLICATE_RATE = 0.05
VOLUME_BAND = (0.5, 1.8)  # vs trailing median


def evaluate(ds: str, reports_dir: str | None = None) -> dict:
    reports_dir = reports_dir or f"{get_paths().reports}/silver"
    with open(f"{reports_dir}/{ds}.json") as f:
        today = json.load(f)

    result = {"ds": ds, "checks": [], "warnings": []}
    n = today.get("events_in", 0)
    if n == 0:
        result["warnings"].append("no booking events landed (weekend with no future bookings?)")
        result["passed"] = True
        return result

    q_rate = today["events_quarantined"] / n
    d_rate = today["events_duplicates_dropped"] / n
    result["checks"].append({"name": "quarantine_rate", "value": round(q_rate, 4),
                             "threshold": MAX_QUARANTINE_RATE, "passed": q_rate <= MAX_QUARANTINE_RATE})
    result["checks"].append({"name": "duplicate_rate", "value": round(d_rate, 4),
                             "threshold": MAX_DUPLICATE_RATE, "passed": d_rate <= MAX_DUPLICATE_RATE})

    history = []
    for path in sorted(glob.glob(f"{reports_dir}/*.json")):
        d = path.rsplit("/", 1)[-1][:-5]
        if d < ds:
            with open(path) as f:
                r = json.load(f)
            if r.get("events_in", 0) > 0 and r.get("trips", 0) > 0:  # compare workdays to workdays
                history.append(r["events_in"])
    history = history[-7:]
    if len(history) >= 3 and today.get("trips", 0) > 0:
        med = statistics.median(history)
        ratio = n / med
        result["checks"].append({"name": "volume_vs_7d_median", "value": round(ratio, 3),
                                 "threshold": list(VOLUME_BAND),
                                 "passed": VOLUME_BAND[0] <= ratio <= VOLUME_BAND[1]})

    if today.get("schema_drift_new_fields"):
        result["warnings"].append(f"schema drift, new fields: {today['schema_drift_new_fields']}")

    result["passed"] = all(c["passed"] for c in result["checks"])
    return result


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ds", required=True)
    res = evaluate(ap.parse_args().ds)
    print(json.dumps(res, indent=2))
    sys.exit(0 if res["passed"] else 1)


if __name__ == "__main__":
    main()
