import json
from datetime import timedelta

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.http.hooks.http import HttpHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import CronTriggerTimetable, dag, task
from warehouse_assets import CARBON_HALFHOURLY

COLUMNS = [
    "period_start",
    "period_end",
    "intensity_forecast",
    "intensity_actual",
    "intensity_index",
    "generation_mix",
]
TABLE = "carbon_halfhourly"


@dag(
    schedule=CronTriggerTimetable("0 0 * * *", timezone="UTC", interval=timedelta(days=1)),
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    default_args={"retries": 3, "retry_delay": timedelta(minutes=2)},
    tags=["uk-energy", "carbon"],
)
def carbon_ingest():
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="warehouse_postgres",
        sql=f"""
            CREATE TABLE IF NOT EXISTS {TABLE} (
                period_start       timestamptz PRIMARY KEY,
                period_end         timestamptz NOT NULL,
                intensity_forecast integer,
                intensity_actual   integer,
                intensity_index    text,
                generation_mix     jsonb,
                loaded_at          timestamptz NOT NULL DEFAULT now()
            )
        """,
    )

    @task
    def extract(data_interval_start=None, data_interval_end=None) -> dict:
        window = f"{data_interval_start.format('YYYY-MM-DDTHH:mm')}Z/{data_interval_end.format('YYYY-MM-DDTHH:mm')}Z"
        hook = HttpHook(method="GET", http_conn_id="carbon_intensity")
        return {
            "start": data_interval_start.isoformat(),
            "intensity": hook.run(endpoint=f"intensity/{window}", extra_options={"timeout": 30}).json()["data"],
            "generation": hook.run(endpoint=f"generation/{window}", extra_options={"timeout": 30}).json()["data"],
        }

    @task
    def transform(raw: dict) -> list[list]:
        start = pendulum.parse(raw["start"])
        # The API also returns the half hour that ends at the window start; it belongs to the previous day.
        intensity = [p for p in raw["intensity"] if pendulum.parse(p["from"]) >= start]
        mix_by_period = {p["from"]: p["generationmix"] for p in raw["generation"]}
        if len(intensity) != 48:
            raise ValueError(f"expected 48 half-hour periods, got {len(intensity)}")
        return [
            [
                p["from"],
                p["to"],
                p["intensity"]["forecast"],
                p["intensity"]["actual"],
                p["intensity"]["index"],
                json.dumps({m["fuel"]: m["perc"] for m in mix_by_period.get(p["from"], [])}),
            ]
            for p in intensity
        ]

    @task(outlets=[CARBON_HALFHOURLY])
    def load(rows: list[list]) -> int:
        PostgresHook(postgres_conn_id="warehouse_postgres").upsert_rows(
            table=TABLE, rows=rows, target_fields=COLUMNS, conflict_fields=["period_start"]
        )
        return len(rows)

    create_table >> load(transform(extract()))


carbon_ingest()
