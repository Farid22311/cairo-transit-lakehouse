import json

from ctl.quality import evaluate


def _write(d, ds, **kw):
    base = {"events_in": 1000, "events_quarantined": 5, "events_duplicates_dropped": 10, "trips": 160,
            "schema_drift_new_fields": []}
    base.update(kw)
    (d / f"{ds}.json").write_text(json.dumps(base))


def test_gate_passes_on_normal_day(tmp_path):
    for i in range(1, 6):
        _write(tmp_path, f"2026-10-0{i}")
    _write(tmp_path, "2026-10-06", schema_drift_new_fields=["experiment_bucket"])
    res = evaluate("2026-10-06", str(tmp_path))
    assert res["passed"] and any("experiment_bucket" in w for w in res["warnings"])


def test_gate_fails_on_quarantine_spike(tmp_path):
    _write(tmp_path, "2026-10-06", events_quarantined=80)
    assert not evaluate("2026-10-06", str(tmp_path))["passed"]


def test_gate_fails_on_volume_drop(tmp_path):
    for i in range(1, 6):
        _write(tmp_path, f"2026-10-0{i}")
    _write(tmp_path, "2026-10-06", events_in=200, events_quarantined=1, events_duplicates_dropped=2)
    res = evaluate("2026-10-06", str(tmp_path))
    assert not res["passed"]
    assert [c for c in res["checks"] if c["name"] == "volume_vs_7d_median"][0]["passed"] is False
