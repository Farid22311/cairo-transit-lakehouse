"""Cross-platform runner (Windows PowerShell, macOS, Linux) - no make or bash needed.

    python run.py all                 # generate -> pipeline -> SCD2 replay -> dbt build
    python run.py all --days 14       # quicker: 2 weeks of data
    python run.py test                # unit tests
    python run.py charts              # README charts
    python run.py <step>              # generate | pipeline | quality | snapshots | dbt
"""
from __future__ import annotations

import argparse
import os
import platform
import shutil
import subprocess
import sys
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent
ENV = dict(os.environ)
ENV["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + ENV.get("PYTHONPATH", "")
ENV.setdefault("LAKE_ROOT", (ROOT / "data").as_posix())
ENV.setdefault("PYSPARK_PYTHON", sys.executable)
ENV.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
PY = sys.executable


def sh(*args: str, cwd: Path = ROOT) -> None:
    print("\n>>", " ".join(args), flush=True)
    r = subprocess.run(list(args), cwd=cwd, env=ENV)
    if r.returncode != 0:
        sys.exit(f"step failed: {' '.join(args)}")


def dbt(*args: str) -> None:
    sh(PY, "-c", "import sys; from dbt.cli.main import cli; sys.exit(cli())", *args, "--profiles-dir", ".",
       cwd=ROOT / "dbt")


def days(start: str, end: str) -> list[str]:
    s, e = date.fromisoformat(start), date.fromisoformat(end)
    return [(s + timedelta(i)).isoformat() for i in range((e - s).days + 1)]


def preflight() -> None:
    if shutil.which("java") is None and not os.environ.get("JAVA_HOME"):
        sys.exit("Java 17+ is required by Spark. Install it (e.g. Temurin 17) and reopen the terminal.")
    if platform.system() == "Windows" and not os.environ.get("HADOOP_HOME"):
        print("WARNING: Spark on native Windows needs winutils.exe + hadoop.dll (HADOOP_HOME).\n"
              "         Easiest fix: run inside WSL2 Ubuntu, or use Docker:\n"
              "         docker compose run --rm pipeline all --days 14\n", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("step", choices=["all", "generate", "pipeline", "quality", "snapshots", "dbt", "test", "charts"])
    ap.add_argument("--start", default="2026-10-01")
    ap.add_argument("--days", type=int, default=60)
    a = ap.parse_args()
    end = (date.fromisoformat(a.start) + timedelta(days=a.days - 1)).isoformat()
    lake = Path(ENV["LAKE_ROOT"])

    steps = ["generate", "pipeline", "quality", "snapshots", "dbt"] if a.step == "all" else [a.step]
    if {"pipeline", "test"} & set(steps):
        preflight()
    for step in steps:
        if step == "generate":
            sh(PY, "-m", "ctl.generate", "--start", a.start, "--days", str(a.days))
        elif step == "pipeline":
            sh(PY, "-m", "ctl.pipeline", "--start", a.start, "--end", end)
        elif step == "quality":
            failed = []
            for f in sorted((lake / "reports" / "silver").glob("*.json")):
                r = subprocess.run([PY, "-m", "ctl.quality", "--ds", f.stem], env=ENV, capture_output=True)
                if r.returncode:
                    failed.append(f.stem)
            print("quality gate:", "all days passed" if not failed else f"FAILED on {failed}")
            if failed:
                sys.exit(1)
        elif step == "snapshots":
            (lake / "warehouse").mkdir(parents=True, exist_ok=True)
            for d in days(a.start, end):
                dbt("snapshot", "--vars", f"{{snapshot_ds: '{d}'}}", "--quiet")
        elif step == "dbt":
            (lake / "warehouse").mkdir(parents=True, exist_ok=True)
            dbt("build", "--exclude", "resource_type:snapshot")
        elif step == "test":
            sh(PY, "-m", "pytest", "-q", "tests")
        elif step == "charts":
            sh(PY, "scripts/make_charts.py")
    print("\ndone.")


if __name__ == "__main__":
    main()
