from datetime import timedelta

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import CronTriggerTimetable, Variable, dag, get_current_context, task
from warehouse_assets import WEATHER_HOURLY

HOURLY_VARIABLES = ["temperature_2m", "wind_speed_10m", "cloud_cover", "shortwave_radiation"]
COLUMNS = ["city", "observed_at", "temperature_c", "wind_kmh", "cloud_pct", "radiation_wm2"]
TABLE = "weather_hourly"


@dag(
    # Airflow 3 cron schedules have a zero-length data interval by default; interval=1 day
    # makes each run cover the previous UTC day, which is what a daily batch load needs.
    schedule=CronTriggerTimetable("0 0 * * *", timezone="UTC", interval=timedelta(days=1)),
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=2)},
    tags=["uk-energy", "weather"],
)
def weather_ingest():
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="warehouse_postgres",
        sql=f"""
            CREATE TABLE IF NOT EXISTS {TABLE} (
                city          text        NOT NULL,
                observed_at   timestamptz NOT NULL,
                temperature_c real,
                wind_kmh      real,
                cloud_pct     real,
                radiation_wm2 real,
                loaded_at     timestamptz NOT NULL DEFAULT now(),
                PRIMARY KEY (city, observed_at)
            )
        """,
    )

    @task
    def get_cities() -> list[dict]:
        # Read at run time, not at module level: top-level Variable reads run on every DAG parse.
        return Variable.get("weather_cities", deserialize_json=True)

    @task(map_index_template="{{ city_name }}")
    def extract(city: dict, data_interval_start=None) -> dict:
        get_current_context()["city_name"] = city["name"]
        day = data_interval_start.to_date_string()
        response = HttpHook(method="GET", http_conn_id="open_meteo").run(
            endpoint="v1/forecast",
            data={
                "latitude": city["latitude"],
                "longitude": city["longitude"],
                "hourly": ",".join(HOURLY_VARIABLES),
                "start_date": day,
                "end_date": day,
                "timezone": "UTC",
            },
            extra_options={"timeout": 30},
        )
        return {"city": city["name"], "hourly": response.json()["hourly"]}

    @task(map_index_template="{{ city_name }}")
    def transform(raw: dict) -> list[list]:
        get_current_context()["city_name"] = raw["city"]
        hourly = raw["hourly"]
        if len(hourly["time"]) != 24:
            raise ValueError(f"{raw['city']}: expected 24 hourly readings, got {len(hourly['time'])}")
        # Nulls stay as None so later quality checks can count gaps instead of losing them.
        return [
            [raw["city"], f"{time}Z", temperature, wind, cloud, radiation]
            for time, temperature, wind, cloud, radiation in zip(
                hourly["time"],
                hourly["temperature_2m"],
                hourly["wind_speed_10m"],
                hourly["cloud_cover"],
                hourly["shortwave_radiation"],
                strict=True,
            )
        ]

    @task(map_index_template="{{ city_name }}")
    def load(rows: list[list]) -> int:
        get_current_context()["city_name"] = rows[0][0]
        # Upsert on (city, observed_at): re-running a day overwrites it instead of duplicating it.
        PostgresHook(postgres_conn_id="warehouse_postgres").upsert_rows(
            table=TABLE, rows=rows, target_fields=COLUMNS, conflict_fields=["city", "observed_at"]
        )
        return len(rows)

    # The asset event is emitted here, after every city has loaded. Putting the outlet on the
    # mapped load task would emit one event per city and could trigger consumers mid-load.
    @task(outlets=[WEATHER_HOURLY])
    def publish(row_counts: list[int]) -> int:
        return sum(row_counts)

    raw = extract.expand(city=get_cities())
    publish(load.expand(rows=transform.expand(raw=raw)))
    create_table >> raw


weather_ingest()
