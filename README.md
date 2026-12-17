# Cairo Transit Lakehouse

**An end-to-end batch lakehouse for an app-based commuter-bus operator in Greater Cairo**: PySpark medallion pipeline, dbt marts with SCD Type 2 history, an Airflow 3 DAG with a data-quality gate, Docker, Terraform for AWS (S3, EMR Serverless, Glue, Athena), and CI that runs the whole pipeline on every push.

![CI](https://github.com/Farid22311/cairo-transit-lakehouse/actions/workflows/ci.yml/badge.svg)

> **Data note:** the operator is fictional and the data is synthetic. A generator models a SWVL-style premium bus service (16 real Cairo corridors, Sunday–Thursday work week, EGP fares, Egypt's summer-time switch), and it deliberately injects the problems real feeds have. Volumes are small enough to run on a laptop. The design is what matters here.

---

## The business questions

An operations manager at a Cairo commuter-bus company wants to know every morning:

1. **Which corridors are late, and when?** Is punctuality a rush-hour problem or a route problem?
2. **Are we selling the seats we run?** What is the load factor by route and departure slot?
3. **Do new riders stick?** What is weekly retention by first-ride cohort?
4. **Who pays?** Revenue by rider tier *as it was when they booked*, not as it is today.

![On-time by hour](docs/img/punctuality_by_hour.png)

| Metric (Oct 1 – Nov 29 2026) | Value |
|---|---|
| Scheduled trips / bookings | 6,720 / 123,697 |
| Booking events processed | 292,876 |
| On-time arrival rate (≤ 5 min late) | 66.7% overall: **74.6% off-peak vs 54.9% in peak slots** |
| Seat load factor | 67.5% |
| Revenue (completed + no-show) | EGP 6.46M |
| Records quarantined / duplicates dropped | 1,485 / 4,227 |

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A[Booking app<br/>JSON events]:::src
        B[Trip schedule<br/>CSV]:::src
        C[Driver app<br/>stop arrivals CSV]:::src
        D[CRM daily<br/>users extract]:::src
    end
    subgraph Lake["Lake (local folder or S3)"]
        L[(landing)] --> BR[(bronze<br/>raw Parquet + audit)]
        BR --> SV[(silver<br/>typed, validated, deduped)]
        BR -. bad rows .-> Q[(quarantine)]
        SV --> QG{quality gate}
        QG --> GD[(gold<br/>fact_bookings<br/>fact_trip_performance)]
    end
    subgraph Warehouse["dbt + DuckDB (or Athena)"]
        GD --> STG[staging] --> INT[intermediate<br/>point-in-time join] --> M[marts]
        SV --> SNAP[snap_users<br/>SCD2] --> INT
    end
    A & B & C & D --> L
    AF[[Airflow 3 DAG<br/>daily 04:30 Cairo]] -. orchestrates .-> BR & SV & QG & GD & SNAP & M
    classDef src fill:#eef,stroke:#88a
```

| Layer | Tech | What happens |
|---|---|---|
| Landing | files | Exactly what upstream dropped: JSONL micro-batches, CSVs, daily full CRM extract |
| Bronze | PySpark → Parquet | Immutable copy. Events kept as the **raw JSON string** plus `_source_file` and `_ingested_at`, so silver can always be replayed |
| Silver | PySpark | Schema contract, 3 timestamp formats parsed, validation rules, dedupe, quarantine with reasons, schema-drift detection |
| Gate | Python | Fails the run on a quarantine spike, a duplicate storm, or a volume anomaly against the trailing 7-workday median |
| Gold | PySpark | Booking state folded from the event stream, plus trip punctuality and load KPIs. Rebuilds only the **affected partitions** |
| Marts | dbt (DuckDB) | Incremental `fct_bookings`, SCD2 snapshot, point-in-time joins, 4 analytical marts, 28 data tests |
| Orchestration | Airflow 3 | Sensor → bronze → silver → gate → gold → dbt snapshot → dbt build → KPI summary |
| Cloud | Terraform | S3 lake with lifecycle rules, EMR Serverless (Spark), Glue catalog + crawler, Athena workgroup with a cost guardrail. Infrastructure is provisioned and validated; the jobs run locally and in CI |

## Engineering decisions worth discussing

| Problem in the data | How the pipeline handles it |
|---|---|
| **At-least-once delivery**: the same event arrives twice, sometimes on different days | Deduplicated by `event_id` in silver (same batch), then again in gold (across days) |
| **Late-arriving events** (2% land a day late), and a booking's events span ~4 days | Gold finds every `trip_date` touched by today's events, re-reads a 3-day landing window, and overwrites only those partitions. Re-runs and out-of-order backfills converge to the same result |
| **Three timestamp formats** (`+03:00`, UTC `Z`, naive local from a legacy app) | One `parse_ts()` coalesces them. Naive values are interpreted in `Africa/Cairo` |
| **Egypt brought summer time back in 2023** (UTC+3 until the last Thursday of October) | Session timezone is `Africa/Cairo`, never a fixed +02:00. A unit test checks both sides of 30 Oct 2026 |
| **Schema evolution**: app v5 adds `app_version` and `device_os`; later an undocumented `experiment_bucket` appears | The contract has optional fields. Unknown keys are reported as drift warnings (first seen 15 Nov), not silently dropped |
| **Bad records** (null `user_id`, negative fares, malformed JSON) | Routed to `quarantine/` with the raw payload and a reason, so they can be fixed and replayed |
| **The CRM sends a full extract daily, with no CDC** | A dbt snapshot builds **SCD Type 2** history (13,637 versions for 12,000 users). Bookings join it *point-in-time*, so revenue by tier is correct historically |
| **Bookings stay mutable for days** | dbt `fct_bookings` is incremental (`delete+insert` on `booking_id`) with a 3-day trailing window |
| **Weekends are Friday and Saturday** | Empty days are expected. The volume check compares workdays with workdays, and weekly marts start on Sunday (`service_week` macro), not on ISO Monday |
| **Idempotency** | Dynamic partition overwrite everywhere. Airflow `catchup=True`, `max_active_runs=1` (the snapshot must see days in order) |
| **Airflow 3 scheduling semantics** | A bare cron string becomes a `CronTriggerTimetable` in Airflow 3, so `ds` would be *today*, before the day's trips run. The DAG uses `CronDataIntervalTimetable`, so the 04:30 run processes the day that just ended |

A dbt test earned its keep during development: `value_in_range(load_factor, 0, 1)` failed on 65 trips. The generator was selling a 2-seat booking into the last seat. The fix went upstream, not into the test.

## Data model

**Gold (Spark, partitioned by `trip_date`)**: `fact_bookings`, `fact_trip_performance`, `dim_routes`, `dim_stops`

**Marts (dbt)**

| Model | Grain | Use |
|---|---|---|
| `fct_bookings` | booking | Incremental. Includes tier / home area *at booking time* |
| `fct_trips` | trip | Punctuality band, delays, load factor, revenue |
| `dim_users` | user | Current attributes plus number of historical changes |
| `mart_route_daily` | route × day | Morning ops report: on-time %, p90 delay, load factor, cancellations, revenue |
| `mart_punctuality_by_hour` | route × departure hour | Rush-hour analysis |
| `mart_user_weekly_retention` | cohort week × week n | Retention curve |
| `mart_revenue_by_segment` | week × tier × payment method | Revenue and promo share |

![Route scorecard](docs/img/route_scorecard.png)
![Retention](docs/img/cohort_retention.png)

## Quality and testing

- **Unit tests (pytest + local Spark):** timestamp parsing across DST, every quarantine rule, dedupe, schema-drift detection, booking-state folding (status priority, cross-day duplicates, no-shows are charged), trip punctuality and load factor, quality-gate thresholds, and **gold idempotency** (re-running an older day after a newer one must not change the result).
- **dbt tests (28, all passing):** unique / not-null / accepted values / relationships, plus custom generic tests (`value_in_range`, `unique_combination`) and singular tests: revenue reconciles between trip grain and booking grain, SCD2 versions never overlap, operated trips always have an arrival, and weekly marts bucket by the Sunday-start work week.
- **Quality gate, in the DAG and in `run.py`, between silver and gold:** quarantine rate ≤ 2%, duplicate rate ≤ 5%, volume within 0.5×–1.8× of the 7-workday median.
- **CI (GitHub Actions):** ruff and pytest, then an **end-to-end run on 14 days of data**, then `terraform fmt` and `terraform validate`.

## Run it

Requires Python 3.11+ and Java 17+.

```bash
pip install -r requirements-dev.txt
python run.py all            # generate 60 days -> bronze/silver/gold -> SCD2 replay -> dbt build (~25 min on 2 cores)
python run.py all --days 14  # quicker
python run.py test           # unit tests
python run.py charts
```

`run.py` works the same on Windows, macOS and Linux (the `Makefile` targets are equivalent shortcuts).
**Windows:** Spark needs `winutils.exe`, so the easiest options are WSL2 (Ubuntu) or Docker, which needs no local Python or Java:

```bash
docker compose run --rm pipeline all --days 14
```

**With Airflow (Docker):**

```bash
make data             # landing zone
make up               # Airflow 3 + Postgres, UI at http://localhost:8080
# enable the DAG "cairo_transit_daily"; catchup backfills from 2026-10-01
```

**On AWS (infrastructure only, for now):**

```bash
cd infra/terraform && terraform init && terraform apply
```

This provisions the cloud side of the lakehouse: the S3 lake, an EMR Serverless application, the Glue catalog and crawler, and an Athena workgroup, with least-privilege IAM. The pipeline itself has been run and tested locally and in CI, **not yet on EMR**. Two things need to change first, and they are listed under *What I would do next*: the quality-gate reports are written to the local filesystem, and the `aws` dbt profile still needs `s3://` paths (or dbt-athena).

## Repository layout

```
src/ctl/
  generate.py          synthetic landing-zone generator (with injected data problems)
  jobs/bronze.py       landing -> bronze
  jobs/silver.py       validation, quarantine, dedupe, schema drift
  jobs/gold.py         affected-partition rebuild of facts
  quality.py           quality gate
  pipeline.py          run / backfill all layers in one Spark session
dbt/                   staging, intermediate, marts, snapshot, tests, macros
airflow/dags/          Airflow 3 TaskFlow DAG
infra/terraform/       S3, EMR Serverless, Glue, Athena, IAM
tests/                 pytest unit tests
.github/workflows/     CI
```

## What I would do next

- Use Apache Iceberg tables in place of plain Parquet partitions, for `MERGE` and time travel.
- Stream the booking events (Kafka → Spark Structured Streaming) to get same-day KPIs.
- Run the jobs on EMR Serverless from Airflow (`EmrServerlessStartJobOperator`). This needs the silver run reports (which the quality gate reads) written to S3 instead of the local disk, and the `aws` dbt profile pointed at `s3://` paths or switched to dbt-athena.
- Add alerting on the quality gate.
- Add a Metabase or Superset dashboard on top of the marts.
