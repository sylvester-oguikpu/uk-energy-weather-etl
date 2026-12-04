from datetime import timedelta

import pendulum
from airflow.providers.common.sql.operators.sql import (
    SQLColumnCheckOperator,
    SQLExecuteQueryOperator,
    SQLTableCheckOperator,
)
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DeadlineAlert, DeadlineReference, SyncCallback, dag, task, task_group
from warehouse_assets import CARBON_HALFHOURLY, GRID_WEATHER_DAILY, WEATHER_HOURLY

CONN_ID = "warehouse_postgres"


@dag(
    # Runs once both sources have published new data, instead of guessing a time with cron.
    schedule=(WEATHER_HOURLY & CARBON_HALFHOURLY),
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    # Each run rebuilds every day; two at once would upsert the same rows and can deadlock.
    max_active_runs=1,
    # Asset-triggered runs have no logical date, so the deadline counts from when the run was queued.
    deadline=DeadlineAlert(
        reference=DeadlineReference.DAGRUN_QUEUED_AT,
        interval=timedelta(minutes=15),
        callback=SyncCallback(
            "deadline_callbacks.log_missed_deadline",
            kwargs={"message": "mart not rebuilt within 15 minutes of both sources landing"},
        ),
    ),
    tags=["uk-energy", "mart"],
)
def grid_weather_daily():
    create_objects = SQLExecuteQueryOperator(
        task_id="create_objects",
        conn_id=CONN_ID,
        sql=[
            """
            CREATE TABLE IF NOT EXISTS grid_weather_daily (
                day                date PRIMARY KEY,
                avg_temperature_c  real,
                avg_wind_kmh       real,
                avg_cloud_pct      real,
                avg_radiation_wm2  real,
                avg_intensity      real,
                min_intensity      integer,
                max_intensity      integer,
                wind_share_pct     real,
                solar_share_pct    real,
                gas_share_pct      real,
                built_at           timestamptz NOT NULL DEFAULT now()
            )
            """,
            # A day is complete when every city it has has all 24 hours and carbon has all 48
            # half-hours. Defined once here so the branch and the build agree on it.
            """
            CREATE OR REPLACE VIEW complete_days AS
            WITH weather_days AS (
                SELECT day
                FROM (
                    SELECT city, (observed_at AT TIME ZONE 'UTC')::date AS day, count(*) AS hours
                    FROM weather_hourly
                    GROUP BY 1, 2
                ) per_city
                GROUP BY day
                HAVING bool_and(hours = 24)
            ),
            carbon_days AS (
                SELECT (period_start AT TIME ZONE 'UTC')::date AS day
                FROM carbon_halfhourly
                GROUP BY 1
                HAVING count(*) = 48
            )
            SELECT day FROM weather_days JOIN carbon_days USING (day)
            """,
        ],
    )

    @task_group
    def check_sources():
        """Hard gate: any failure here stops the run before bad values reach the mart."""
        SQLColumnCheckOperator(
            task_id="weather_values",
            conn_id=CONN_ID,
            table="weather_hourly",
            column_mapping={
                "temperature_c": {"null_check": {"equal_to": 0}, "min": {"geq_to": -40}, "max": {"leq_to": 45}},
                "wind_kmh": {"min": {"geq_to": 0}, "max": {"leq_to": 250}},
                "cloud_pct": {"min": {"geq_to": 0}, "max": {"leq_to": 100}},
                "radiation_wm2": {"min": {"geq_to": 0}, "max": {"leq_to": 1400}},
            },
        )
        SQLTableCheckOperator(
            task_id="weather_table",
            conn_id=CONN_ID,
            table="weather_hourly",
            checks={"no_future_hours": {"check_statement": "MAX(observed_at) <= now()"}},
        )
        # Nulls in intensity_actual are allowed: the operator publishes actuals with a lag,
        # so the newest half-hours can still be null when the nightly load runs.
        SQLColumnCheckOperator(
            task_id="carbon_values",
            conn_id=CONN_ID,
            table="carbon_halfhourly",
            column_mapping={
                "intensity_forecast": {"null_check": {"equal_to": 0}, "min": {"geq_to": 0}, "max": {"leq_to": 1000}},
                "intensity_actual": {"min": {"geq_to": 0}, "max": {"leq_to": 1000}},
            },
        )
        SQLTableCheckOperator(
            task_id="carbon_table",
            conn_id=CONN_ID,
            table="carbon_halfhourly",
            checks={
                "known_index_values": {
                    "check_statement": "bool_and(intensity_index IN ('very low', 'low', 'moderate', 'high', 'very high'))"
                },
                "mix_has_wind": {"check_statement": "bool_and(generation_mix ? 'wind')"},
            },
        )

    @task.branch
    def choose_path() -> str:
        complete = PostgresHook(postgres_conn_id=CONN_ID).get_first("SELECT count(*) FROM complete_days")[0]
        print(f"{complete} complete day(s) available")
        return "build_mart" if complete else "skip_build"

    # Asset-triggered runs have no data interval, so this rebuilds every complete day.
    # The tables are small and the upsert makes the rebuild safe to repeat.
    build_mart = SQLExecuteQueryOperator(
        task_id="build_mart",
        conn_id=CONN_ID,
        outlets=[GRID_WEATHER_DAILY],
        sql="""
            WITH weather AS (
                SELECT (observed_at AT TIME ZONE 'UTC')::date AS day,
                       avg(temperature_c)  AS avg_temperature_c,
                       avg(wind_kmh)       AS avg_wind_kmh,
                       avg(cloud_pct)      AS avg_cloud_pct,
                       avg(radiation_wm2)  AS avg_radiation_wm2
                FROM weather_hourly
                GROUP BY 1
            ),
            carbon AS (
                SELECT (period_start AT TIME ZONE 'UTC')::date AS day,
                       avg(intensity_actual)                   AS avg_intensity,
                       min(intensity_actual)                   AS min_intensity,
                       max(intensity_actual)                   AS max_intensity,
                       avg((generation_mix ->> 'wind')::real)  AS wind_share_pct,
                       avg((generation_mix ->> 'solar')::real) AS solar_share_pct,
                       avg((generation_mix ->> 'gas')::real)   AS gas_share_pct
                FROM carbon_halfhourly
                GROUP BY 1
            )
            INSERT INTO grid_weather_daily (
                day, avg_temperature_c, avg_wind_kmh, avg_cloud_pct, avg_radiation_wm2,
                avg_intensity, min_intensity, max_intensity,
                wind_share_pct, solar_share_pct, gas_share_pct
            )
            SELECT w.day, w.avg_temperature_c, w.avg_wind_kmh, w.avg_cloud_pct, w.avg_radiation_wm2,
                   c.avg_intensity, c.min_intensity, c.max_intensity,
                   c.wind_share_pct, c.solar_share_pct, c.gas_share_pct
            FROM weather w
            JOIN carbon c USING (day)
            JOIN complete_days USING (day)
            ON CONFLICT (day) DO UPDATE SET
                avg_temperature_c = excluded.avg_temperature_c,
                avg_wind_kmh      = excluded.avg_wind_kmh,
                avg_cloud_pct     = excluded.avg_cloud_pct,
                avg_radiation_wm2 = excluded.avg_radiation_wm2,
                avg_intensity     = excluded.avg_intensity,
                min_intensity     = excluded.min_intensity,
                max_intensity     = excluded.max_intensity,
                wind_share_pct    = excluded.wind_share_pct,
                solar_share_pct   = excluded.solar_share_pct,
                gas_share_pct     = excluded.gas_share_pct,
                built_at          = now()
        """,
    )

    skip_build = EmptyOperator(task_id="skip_build")

    # The default trigger rule (all_success) would skip this whenever either branch is skipped,
    # which is always. This rule runs it after whichever branch actually ran.
    @task(trigger_rule="none_failed_min_one_success")
    def summarise() -> None:
        days, latest = PostgresHook(postgres_conn_id=CONN_ID).get_first(
            "SELECT count(*), max(day) FROM grid_weather_daily"
        )
        print(f"grid_weather_daily holds {days} day(s), latest {latest}")

    create_objects >> check_sources() >> choose_path() >> [build_mart, skip_build] >> summarise()


grid_weather_daily()
