# UK energy and weather ETL

An Apache Airflow 3 pipeline that measures how clean Great Britain's electricity is each day and relates it to the weather. It loads hourly weather for six GB cities and the grid's half-hourly carbon intensity and fuel mix, checks the data, builds a daily table joining the two, and publishes a daily summary once a person approves it.

## Architecture

```mermaid
flowchart LR
    OM[Open-Meteo API] --> WI[weather_ingest<br/>daily 00:00 UTC]
    CI[Carbon Intensity API] --> CG[carbon_ingest<br/>daily 00:00 UTC]
    WI --> WH[(weather_hourly)]
    CG --> CH[(carbon_halfhourly)]
    WH -- asset event --> GD[grid_weather_daily<br/>runs when both update]
    CH -- asset event --> GD
    GD --> MART[(grid_weather_daily)]
    MART --> PR[publish_daily_report<br/>daily 07:00 UTC]
    PR -- approved --> REP[(published_reports)]
```

Everything runs locally with Docker Compose: Airflow (API server, scheduler, DAG processor, triggerer, Celery worker), Redis, Postgres and pgAdmin. The pipeline's tables live in a `warehouse` database, separate from Airflow's own metadata database on the same Postgres server.

## DAGs

| DAG | Runs | What it does |
|---|---|---|
| `weather_ingest` | Daily at 00:00 UTC, for the previous UTC day | Reads the city list from the `weather_cities` Variable and fetches each city's hourly temperature, wind speed, cloud cover and solar radiation, one mapped task per city. Upserts into `weather_hourly`, then emits the `weather_hourly` asset event once every city has loaded. |
| `carbon_ingest` | Daily at 00:00 UTC, for the previous UTC day | Fetches the 48 half-hourly carbon intensity values and generation mixes for the day and upserts them into `carbon_halfhourly`. |
| `grid_weather_daily` | When **both** source assets have updated | Runs quality checks on both sources, works out which days are complete, and rebuilds the daily mart for those days. Skips the build when no day is complete. |
| `publish_daily_report` | Daily at 07:00 UTC | Drafts a one-paragraph summary of the latest day and waits for a person to approve it in the Airflow UI before writing it to `published_reports`. |

## Warehouse tables

| Table | Grain | Key |
|---|---|---|
| `weather_hourly` | one row per city per hour | `(city, observed_at)` |
| `carbon_halfhourly` | one row per half-hour; fuel mix stored as JSON | `period_start` |
| `grid_weather_daily` | one row per day: average weather across cities, average/min/max carbon intensity, wind, solar and gas shares | `day` |
| `published_reports` | one approved report per day | `day` |
| `complete_days` (view) | days where every city has 24 hours and carbon has 48 half-hours | `day` |

## How it stays correct

- **Each run loads one fixed day.** The producers use a `CronTriggerTimetable` with a one-day interval, so the run at 00:00 on 3 December loads 2 December. Re-running it loads the same day again.
- **Loads are idempotent.** Every table is upserted on its natural key, so retries, re-runs and backfills overwrite rows instead of duplicating them.
- **Retries cover temporary API failures.** Ingest tasks retry three times, two minutes apart. A failure in one city does not block the others.
- **Bad data stops the run; incomplete data skips the build.** Out-of-range values, or nulls in columns that must be filled (temperature, forecast intensity), fail the mart's `check_sources` task group, so nothing bad reaches the mart. A day that is merely incomplete is left out, and when no complete day exists, the build is skipped rather than failed.
- **No partial-day triggers.** The weather asset event is emitted by a single `publish` task after all six cities have loaded, never by the per-city load tasks.
- **One mart rebuild at a time.** `max_active_runs=1` stops concurrent rebuilds from upserting the same rows.
- **Deadline alert.** If the mart is not rebuilt within 15 minutes of being queued, a callback in `plugins/deadline_callbacks.py` logs a `DEADLINE MISSED` warning. Swap it for a Slack or email notifier in a real deployment.
- **Human approval with a safe default.** The report waits up to 4 hours for approval. No answer counts as a rejection, and a rejection skips publishing rather than failing the run.

## Quick start

Requirements: Docker with Docker Compose v2, and at least 4 GB of memory allocated to Docker (8 GB recommended).

```bash
git clone https://github.com/sylvester-oguikpu/uk-energy-weather-etl.git
cd uk-energy-weather-etl

# Local configuration from the committed examples
cp .env.example .env
cp config/connections.example.json config/connections.json
cp pgadmin/pgpass.example pgadmin/pgpass

# In .env: set AIRFLOW_UID to the output of `id -u`, and set FERNET_KEY to a new key:
docker run --rm apache/airflow:3.4.0 python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"

# Initialise Airflow's database, create the admin user and seed connections and variables
docker compose up airflow-init

# Start everything
docker compose up -d
```

| Service | URL | Login |
|---|---|---|
| Airflow | http://localhost:8080 | `airflow` / `airflow` |
| pgAdmin | http://localhost:5050 | none (the warehouse server is pre-registered) |

On first start, Postgres creates the `warehouse` database, and `airflow-init` imports the connections from `config/connections.json` and the city list from `config/variables.json`. Entries that already exist are kept, so changes made in the UI survive restarts.

## Operating the pipeline

**Start the daily schedule.** New DAGs start paused. Unpause `weather_ingest`, `carbon_ingest`, `grid_weather_daily` and `publish_daily_report` in the UI.

**Load history.** Backfill both producers over the same window. The window is in run dates, and each run loads the day before, so this loads 1 to 30 November:

```bash
for dag in weather_ingest carbon_ingest; do
  docker compose exec airflow-scheduler airflow backfill create \
    --dag-id "$dag" --from-date 2026-11-02 --to-date 2026-12-01 --max-active-runs 3
done
```

The DAGs must be unpaused for backfill runs to start. When both backfills finish, trigger `grid_weather_daily` once by hand: the two backfills end at different times, so the last asset events may not pair up, and one manual run rebuilds every complete day.

**Add or change cities.** Edit the `weather_cities` Variable (Admin → Variables). The next run creates one task per city in the list.

**Approve reports.** Open the `approve_report` task of a `publish_daily_report` run and choose Approve or Reject.

**Reset everything.** `docker compose down -v` deletes all data, including the warehouse. The next `docker compose up` recreates the database and re-seeds the configuration. Reload data with a backfill.

## Results: November 2026

Over 32 days (1 November to 2 December 2026):

- Carbon intensity tracked the wind closely. The correlation between the daily wind share of generation and the average carbon intensity was **-0.89**, and between average wind speed across the six cities and carbon intensity, **-0.60**.
- **Cleanest day:** 28 November, averaging 109 gCO2/kWh with wind supplying 47% of generation.
- **Dirtiest days:** 7 to 9 November, averaging about 260 gCO2/kWh, with wind at 2 to 4% and average wind speeds of 4 to 8 km/h.

## Project layout

```
dags/
  weather_ingest.py          Open-Meteo -> weather_hourly
  carbon_ingest.py           Carbon Intensity API -> carbon_halfhourly
  grid_weather_daily.py      quality checks, complete-day branch, daily mart
  publish_daily_report.py    report draft, approval, publish
  warehouse_assets.py        the warehouse tables as Airflow assets
plugins/
  deadline_callbacks.py      callback run when the mart misses its deadline
config/
  connections.example.json   copy to connections.json (git-ignored)
  variables.json             city list, seeded into the weather_cities Variable
postgres-init/
  01-create-warehouse.sql    creates the warehouse database on first start
pgadmin/
  servers.json               pre-registered warehouse server
  pgpass.example             copy to pgpass (git-ignored)
docker-compose.yaml          Airflow 3.4 official compose file, plus warehouse seeding and pgAdmin
```

## Data sources and licences

- **Weather:** [Open-Meteo](https://open-meteo.com/) forecast API. Data licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/). The free API is for non-commercial use only and is limited to 10,000 calls per day. This pipeline makes six calls a day.
- **Grid carbon intensity:** [Carbon Intensity API](https://carbonintensity.org.uk/), developed by the National Energy System Operator (NESO) with Environmental Defense Fund Europe, the University of Oxford Department of Computer Science and WWF. Licensed under [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).

## Limitations

- Carbon intensity is the national figure for Great Britain. Northern Ireland is not covered, and regional differences are averaged out.
- The daily weather figures are unweighted averages across six cities, not a population- or generation-weighted national measure.
- The newest half-hours can lack an `actual` intensity value at 00:00 UTC, because the operator publishes actuals with a lag. Those values stay null and are excluded from the daily averages.
- The credentials in the example files (`airflow` / `airflow`) and pgAdmin's no-login mode are for local use only. pgAdmin is bound to localhost for that reason; the Airflow UI on port 8080 is published on all interfaces, as in the official compose file, so run this only on a trusted network or bind it to `127.0.0.1` too.

## License

The code is released under the [MIT License](LICENSE). The weather and carbon intensity data it downloads are not covered by it and remain under their providers' CC BY 4.0 terms (see [Data sources and licences](#data-sources-and-licences)).
