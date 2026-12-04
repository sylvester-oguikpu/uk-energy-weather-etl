import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import dag
from warehouse_assets import CARBON_HALFHOURLY, GRID_WEATHER_DAILY, WEATHER_HOURLY

CONN_ID = "warehouse_postgres"


@dag(
    # Runs once both sources have published new data, instead of guessing a time with cron.
    schedule=(WEATHER_HOURLY & CARBON_HALFHOURLY),
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    # Each run rebuilds every day; two at once would upsert the same rows and can deadlock.
    max_active_runs=1,
    tags=["uk-energy", "mart"],
)
def grid_weather_daily():
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id=CONN_ID,
        sql="""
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
    )

    # Asset-triggered runs have no data interval, so this rebuilds every day present in both
    # sources. The tables are small and the upsert makes the rebuild safe to repeat.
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

    create_table >> build_mart


grid_weather_daily()
