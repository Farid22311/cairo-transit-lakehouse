"""Daily lakehouse run for the Cairo commuter-bus platform (Airflow 3).

    landing ready? -> bronze -> silver -> quality gate -> gold -> dbt snapshot -> dbt build -> publish

* Scheduled 04:30 Cairo time, after the CRM extract (03:00) and app event export land.
* CronDataIntervalTimetable, not a bare cron string: Airflow 3 turns a cron string into a
  CronTriggerTimetable, whose `ds` is the run day itself (today, before any trips have run).
  With a data interval, the 04:30 run on day D+1 processes `ds` = D, the day that just finished.
* catchup=True + idempotent jobs  => `airflow dags backfill` re-creates history safely.
* max_active_runs=1               => the SCD2 snapshot must see days in order.
* The quality gate stops bad data before it reaches gold / dashboards.
"""
from __future__ import annotations

import json
import os
from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

PROJECT = os.environ.get("CTL_PROJECT_DIR", "/opt/project")
LAKE_ROOT = os.environ.get("LAKE_ROOT", f"{PROJECT}/data")
# Added on top of the worker's environment (append_env=True), so JAVA_HOME, HOME and
# SPARK_MASTER from docker-compose still reach Spark and dbt.
ENV = {"PYTHONPATH": f"{PROJECT}/src", "LAKE_ROOT": LAKE_ROOT}
DBT = f"cd {PROJECT}/dbt && dbt --no-use-colors"
DBT_FLAGS = "--profiles-dir . --target local"


@dag(
    dag_id="cairo_transit_daily",
    schedule=CronDataIntervalTimetable("30 4 * * *", timezone="Africa/Cairo"),
    start_date=pendulum.datetime(2026, 10, 1, tz="Africa/Cairo"),
    catchup=True,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5), "owner": "data-eng"},
    tags=["lakehouse", "spark", "dbt"],
    doc_md=__doc__,
)
def cairo_transit_daily():
    @task.sensor(poke_interval=300, timeout=60 * 60 * 3, mode="reschedule")
    def landing_ready(ds=None) -> bool:
        """Wait until the users extract for `ds` exists (it lands every day, weekends included)."""
        return os.path.exists(f"{LAKE_ROOT}/landing/users/dt={ds}")

    bronze = BashOperator(task_id="bronze", bash_command="python -m ctl.jobs.bronze --ds {{ ds }}", env=ENV, append_env=True)
    silver = BashOperator(task_id="silver", bash_command="python -m ctl.jobs.silver --ds {{ ds }}", env=ENV, append_env=True)
    quality_gate = BashOperator(task_id="quality_gate", bash_command="python -m ctl.quality --ds {{ ds }}",
                                env=ENV, append_env=True)
    gold = BashOperator(task_id="gold", bash_command="python -m ctl.jobs.gold --ds {{ ds }}", env=ENV, append_env=True)

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=f"{DBT} snapshot {DBT_FLAGS} --vars '{{snapshot_ds: \"{{{{ ds }}}}\"}}'",
        env=ENV,
        append_env=True,
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT} build {DBT_FLAGS} --exclude resource_type:snapshot",
        env=ENV,
        append_env=True,
    )

    @task
    def publish_summary(ds=None):
        """Log the day's headline KPIs (swap for a Slack webhook in production)."""
        import duckdb

        con = duckdb.connect(f"{LAKE_ROOT}/warehouse/cairo_transit.duckdb", read_only=True)
        row = con.execute(f"""
            select sum(operated_trips), round(avg(on_time_rate), 3), round(sum(seats_booked)/sum(seats_offered), 3),
                   sum(revenue_egp)
            from marts.mart_route_daily where trip_date = date '{ds}'
        """).fetchone()
        summary = dict(zip(["operated_trips", "on_time_rate", "load_factor", "revenue_egp"], row, strict=True))
        print(json.dumps({"ds": ds, **{k: (float(v) if v is not None else None) for k, v in summary.items()}}))
        return summary

    landing_ready() >> bronze >> silver >> quality_gate >> gold >> dbt_snapshot >> dbt_build >> publish_summary()


cairo_transit_daily()
