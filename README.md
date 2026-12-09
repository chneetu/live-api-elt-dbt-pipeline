# Automated Live-API-to-Warehouse ELT & Data Quality Pipeline (`live-api-elt-dbt-pipeline`)

An end-to-end **Live API ELT Pipeline** ingesting hourly air quality data from the **Open-Meteo Air Quality API** for major Indian cities (**Delhi NCR**, **Bengaluru**, **Mumbai**, **Chennai**) into **DuckDB** and transforming it with **dbt Core**, backed by **pytest** unit tests, source freshness checks, and **GitHub Actions** workflows.

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![DuckDB](https://img.shields.io/badge/DuckDB-Warehouse-FFF000?logo=duckdb&logoColor=black)
![dbt Core](https://img.shields.io/badge/dbt%20Core-Transformations-FF694B?logo=dbt&logoColor=white)
![GitHub Actions](https://img.shields.io/badge/GitHub%20Actions-CI%2FCD-2088FF?logo=githubactions&logoColor=white)

## Contents

* [Architecture](#architecture)

* [Pipeline Layers & Components](#pipeline-layers--components)

* [Quickstart](#quickstart)

* [Visual Proof & Verification](#visual-proof--verification)

---

## Architecture

```
  Open-Meteo Air Quality API
               │
               ▼
   fetch_api_data.py (Parquet + run metadata)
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

---

## Pipeline Layers & Components

| Layer / Component | Path / Tool | Role & Key Details | 
| ----- | ----- | ----- | 
| **API Ingestion** | `ingestion/fetch_api_data.py` | Pulls hourly air quality data for `Delhi NCR`, `Bengaluru`, `Mumbai`, and `Chennai` (with `--fixture` offline support) and writes Parquet files with run metadata | 
| **Idempotent Load** | `ingestion/load_raw_to_warehouse.py` | Loads raw Parquet batches into DuckDB safely so re-runs do not duplicate records | 
| **Staging Models** | `dbt_project/models/staging/` (`view`) | Deduplicates overlapping observations, normalizes timestamps to UTC, and generates `observation_sk` | 
| **Mart Models** | `dbt_project/models/marts/` (`table` / `incremental merge`) | Builds `dim_locations` and `fct_daily_city_air_quality` with incremental `merge` updates and a 7-day rolling AQI calculation | 
| **Unit & Data Tests** | `tests_unit/`, `dbt source freshness`, `dbt build` | Validates Python ingestion logic via `pytest`, checks source freshness, and runs dbt model/quality checks | 
| **CI & Scheduling** | `.github/workflows/ci.yml`, `scheduled_elt.yml` | Runs `ci.yml` on pull requests and `scheduled_elt.yml` on a daily schedule | 

---

## Quickstart

Set up your virtual environment and run the unit tests, ingestion scripts, and dbt pipeline from the project root:

```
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

---

## Visual Proof & Verification

* **dbt Docs Lineage Graph (DAG):** `<!-- ![dbt Lineage Graph](docs/lineage_dag.png) -->` — Lineage from `raw` API ingestion → `staging` → `dim_locations` & `fct_daily_city_air_quality`.

* **Test & Build Output:** `<!-- ![Test & Build Output](docs/test_build_pass.png) -->` — Terminal output showing `pytest`, `dbt source freshness`, and `dbt build` passing.

* **GitHub Actions Workflows:** `<!-- ![GitHub Actions Workflows](docs/github_workflows_pass.png) -->` — Green status on `ci.yml` (PR checks) and `scheduled_elt.yml` (scheduled runs).