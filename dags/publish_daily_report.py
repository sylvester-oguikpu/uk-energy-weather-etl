from datetime import timedelta

import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.hitl import ApprovalOperator
from airflow.sdk import CronTriggerTimetable, dag, task
from warehouse_assets import GRID_WEATHER_DAILY

CONN_ID = "warehouse_postgres"


@dag(
    schedule=CronTriggerTimetable("0 7 * * *", timezone="UTC"),
    start_date=pendulum.datetime(2026, 11, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["uk-energy", "report"],
)
def publish_daily_report():
    @task(inlets=[GRID_WEATHER_DAILY])
    def draft_report() -> dict:
        row = PostgresHook(postgres_conn_id=CONN_ID).get_first(
            """
            SELECT day, avg_intensity, min_intensity, max_intensity, wind_share_pct, gas_share_pct,
                   avg_wind_kmh, avg_temperature_c,
                   avg(avg_intensity) OVER (ORDER BY day ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING)
            FROM grid_weather_daily
            ORDER BY day DESC
            LIMIT 1
            """
        )
        if row is None:
            raise ValueError("grid_weather_daily is empty; nothing to report")
        day, avg_ci, min_ci, max_ci, wind_pct, gas_pct, wind_kmh, temp_c, week_ci = row
        trend = f" (previous 7 days: {week_ci:.0f})" if week_ci is not None else ""
        text = (
            f"GB grid on {day}: average carbon intensity {avg_ci:.0f} gCO2/kWh{trend}, "
            f"ranging {min_ci} to {max_ci}. Wind supplied {wind_pct:.1f}% and gas {gas_pct:.1f}%. "
            f"Across six cities the average wind speed was {wind_kmh:.1f} km/h and temperature {temp_c:.1f} °C."
        )
        return {"day": day.isoformat(), "text": text}

    report = draft_report()

    # Defers to the triggerer while waiting, so a pending review does not hold a worker slot.
    # No answer within the timeout counts as a rejection.
    approve = ApprovalOperator(
        task_id="approve_report",
        subject="Publish the GB grid report for {{ ti.xcom_pull(task_ids='draft_report')['day'] }}?",
        body="{{ ti.xcom_pull(task_ids='draft_report')['text'] }}",
        defaults="Reject",
        response_timeout=timedelta(hours=4),
    )

    @task
    def publish(report: dict) -> None:
        PostgresHook(postgres_conn_id=CONN_ID).run(
            [
                """
                CREATE TABLE IF NOT EXISTS published_reports (
                    day          date PRIMARY KEY,
                    report       text NOT NULL,
                    published_at timestamptz NOT NULL DEFAULT now()
                )
                """,
                """
                INSERT INTO published_reports (day, report) VALUES (%(day)s, %(text)s)
                ON CONFLICT (day) DO UPDATE SET report = excluded.report, published_at = now()
                """,
            ],
            parameters=report,
        )

    report >> approve >> publish(report)


publish_daily_report()
