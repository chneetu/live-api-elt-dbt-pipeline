# Automated Live-API-to-Warehouse ELT & Data Quality Pipeline (`live-api-elt-dbt-pipeline`)

An end-to-end **Live API ELT Pipeline** ingesting hourly air quality data from the **Open-Meteo Air Quality API** for major Indian cities (`Delhi NCR`, `Bengaluru`, `Mumbai`, `Chennai`) into **DuckDB** and transforming it with **dbt Core**.

## Architecture

```text
Open-Meteo Air Quality API ──▶ fetch_api_data.py (Parquet + metadata)
                                         │
                                         ▼
                             load_raw_to_warehouse.py (Idempotent DuckDB)
                                         │
                                         ▼
                               dbt Staging (view)
                        (dedup, UTC cast, observation_sk)
                                         │
                                         ▼
                                dbt Marts (table / incremental merge)
                   (dim_locations, fct_daily_city_air_quality + 7d rolling AQI)
                                         │
                                         ▼
                      GitHub Actions (ci.yml on PR | scheduled_elt.yml daily)
```

## Quickstart

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 1. Run Python unit tests
pytest tests_unit/ -v

# 2. Fetch live API data (or add --fixture for offline mode)
python ingestion/fetch_api_data.py --past-days 2

# 3. Idempotently load raw Parquet into DuckDB
python ingestion/load_raw_to_warehouse.py

# 4. Run dbt deps, source freshness, and dbt build
cd dbt_project
dbt deps --profiles-dir .
dbt source freshness --profiles-dir .
dbt build --profiles-dir .
```
