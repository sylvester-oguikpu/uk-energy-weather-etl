"""Warehouse tables as Airflow assets, shared by the producing and consuming DAGs."""

from airflow.sdk import Asset

WAREHOUSE = "postgres://postgres:5432/warehouse/public"

WEATHER_HOURLY = Asset(name="weather_hourly", uri=f"{WAREHOUSE}/weather_hourly")
CARBON_HALFHOURLY = Asset(name="carbon_halfhourly", uri=f"{WAREHOUSE}/carbon_halfhourly")
GRID_WEATHER_DAILY = Asset(name="grid_weather_daily", uri=f"{WAREHOUSE}/grid_weather_daily")
