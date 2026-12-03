# Climate and Air Quality Data Pipeline — Almaty

[![CI](https://github.com/YVMikh/my-airflow-docker/actions/workflows/python-app.yml/badge.svg?branch=main)](https://github.com/YVMikh/my-airflow-docker/actions/workflows/python-app.yml)

## Project Overview

This Data Engineering project collects, consolidates, and transforms air quality and weather data for Almaty, Kazakhstan, from publicly available sources.

The project implements an automated, multi-layer ELT pipeline. Airflow loads raw observations from external sources into PostgreSQL, and dbt Core transforms them into analytical datasets. Load monitoring and data quality checks are written to a dedicated `monitoring` schema. The local infrastructure runs in Docker Compose, while dbt is executed in a separate Python environment.

The project also includes a Google BigQuery implementation of the weather transformation layer, demonstrating cross-database SQL compatibility through shared dbt models, adapter-specific Jinja macros, and separate deployment targets. The BigQuery implementation was validated against PostgreSQL using automated data tests and full row-level comparison of a historical weather dataset.

**Project status:** Active development. Ingestion, monitoring, staging, intermediate models, dbt tests, and automated CI checks are implemented. Cross-database validation of the weather models in BigQuery Sandbox is completed. The marts layer and BI dashboards are planned.

For implementation details, reproducibility instructions, and validation results, see the [BigQuery Port — Weather Pipeline](bigquery/README.md).

## Objectives

- Automate data collection from public air quality and weather sources.
- Consolidate observations from several sources in one PostgreSQL database.
- Load data incrementally and idempotently, with independent watermarks per source.
- Aggregate multi-station observations into stable geographical clusters, preserving the distribution of values within each cluster (maximum, minimum, mean, and median).
- Track load history and data quality in a dedicated monitoring schema.
- Build analytical models for future BI visualization in Apache Superset: a long-format air quality model as the main integration model, and a model that joins air quality with weather.

## Technology Stack

| Component | Purpose |
|---|---|
| Python / Pandas | Data extraction and processing; Python-based cross-database result validation |
| Apache Airflow 2.10.5 | Orchestration, scheduling, task dependencies |
| PostgreSQL | Primary database for raw, transformed, and monitoring data |
| Google BigQuery (Sandbox) | Cloud data warehouse for weather model portability and validation |
| dbt Core 1.12.7 | Layered transformations, model management, data tests, cross-database SQL compatibility |
| dbt-postgres 1.11.0 / dbt-bigquery 1.12.4 | Database adapters for separate deployment targets |
| Google Cloud CLI / bq | Cloud authentication, explicit-schema data loading, and query execution |
| Docker Compose | Containerized local infrastructure |
| Git | Version control |
| GitHub Actions | Continuous integration |
| Flake8 / SQLFluff | Python and SQL linting |
| pytest | Python unit testing |

The SQLFluff configuration explicitly defines a PostgreSQL target in the Jinja context, allowing shared cross-database macros to be linted without a live database connection. Local Python virtual environments are excluded from Flake8 checks.

## Data Sources

| Source | Content | Coverage |
|---|---|---|
| [AirData.kz](https://airdata.kz) ([GitHub archives](https://github.com/qazybekb/AirDatakz-OpenData), `csv.gz`) | 9 pollutants: PM2.5, PM10, NO2, NO, SO2, CO, O3, H2S, TSP | Station-level observations, grouped into geographical clusters |
| Open-Meteo archive API | Hourly weather for the point 43.2565, 76.9285 (UTC). Models: `ecmwf_ifs`, `era5`, `era5_land` | Since 2020-01-01 |
| METAR reports, Almaty airport (UAAA, via Iowa Environmental Mesonet) | Observed weather at the airport | Since 2020-01-01 |

`era5_land` provides only temperature and humidity.

All measurement timestamps represent UTC. Open-Meteo provides hourly weather records, while METAR and air quality observations may have sub-hourly timestamps. The dbt transformation layer aligns these observations to a common hourly grain.

## Architecture

```
Sources ──► Airflow DAGs ──► PostgreSQL raw ──► dbt staging ──► dbt intermediate ──► (marts, planned)
                  │                                   │
                  └──────────► monitoring schema ◄────┘
```

### 1. Ingestion — Airflow

Each source has an `_init` DAG (full historical load) and a `_sync` DAG (scheduled update):

| Source | DAGs |
|---|---|
| Air quality | `almaty_air_raw_init`, `almaty_air_raw_sync` |
| Open-Meteo | `almaty_weather_openmeteo_init`, `almaty_weather_openmeteo_sync` |
| METAR | `almaty_weather_metar_init`, `almaty_weather_metar_sync` |

Common mechanisms:

- **Independent watermarks** per source, stored in `monitoring.etl_watermarks`.
- **Idempotent writes**: `ON CONFLICT` with unique keys, so repeated loads do not create duplicates.
- **Recheck window** to pick up revised values: 3 days for air quality and METAR, 10 days for Open-Meteo.
- **Atomic load**: data, watermark, and load log are written in a single transaction.
- **Load modes**: `incremental` and `full`.
- **Memory-efficient download**: air quality archives are downloaded in 16 KB chunks to disk. Unchanged archives are skipped by ETag.
- **Schedule**: daily at 16:00 (Asia/Almaty), `catchup=False`.
- **Graceful initialization**: a configurable default watermark is used when no watermark exists yet.
- **Error handling**: controlled exception handling during ingestion and database operations.

### 2. Monitoring — `monitoring` schema

Tables: `etl_watermarks`, `etl_load_log`, `dq_run_results`, `source_coverage`.

Raw-layer checks record their results in `dq_run_results` and do not stop the DAG:

- **Air quality**: empty, negative, and future values; empty cluster; freshness; lag relative to other sources.
- **Open-Meteo**: value ranges, share of empty values, empty tail, gaps, jumps, grid changes, revised values, freshness.
- **METAR**: value ranges, empty key fields, empty wind direction when wind is present, dew point above temperature, observation density, gaps, jumps, freshness.

Alerting on `warn` and `alert` results is not implemented yet.

### 3. Staging Layer — dbt

**Air quality** (9 models, one macro `stg_air_quality_hourly`):

- Materialized as tables with a unique index.
- Invalid records are filtered out (NULL values and values below zero).
- Observations from independent sensors in the same geographical cluster are consolidated.
- Timestamps are truncated to the hour with `date_trunc`. For each pollutant, cluster, and hour, the model computes `MAX`, `MIN`, `AVG`, and the median (`percentile_cont(0.5)`) of `value_ugm3`.
- Keeping all four statistics preserves the spread of readings within a cluster and separates local spikes from cluster-wide pollution.
- Aggregation at this layer prevents row multiplication in later joins.

**Weather**: `stg_weather_openmeteo` and `stg_weather_metar`, materialized as views. METAR reports with obvious typos are nulled and flagged.

### 4. Intermediate Layer — dbt

| Model | Description |
|---|---|
| `int_air_quality_hourly` | Main integration model for air quality, in long format: one row per hour, geographical cluster, and pollutant, with four statistics (max, min, mean, median) and the number of stations. Physical table with a unique index on the grain. Pollutant codes: `pm25`, `pm10`, `so2`, `h2s`, `no2`, `no`, `o3`, `tsp`, `co` |
| `int_almaty_air_quality` | Wide-format layer kept for compatibility. Physical table with one row per hour and cluster, built with Jinja loops over the 9 pollutants, with four statistics per pollutant. Nitrogen oxide columns use the `pm_no_` prefix |
| `int_weather_hourly` | Hourly weather built from the primary model (`ecmwf_ifs`) and METAR |
| `int_almaty_air_quality_weather` | Air quality joined with hourly weather |

**Performance optimization.** The first version of the wide table was built in an uncontrolled and redundant way: a data fan-out in the `JOIN` multiplied rows, and the table grew to 8 GB. The build was redesigned: aggregation was moved to the staging layer, and the table is now assembled from a single grid of keys with joins on a unique grain (hour and cluster). The table shrank from 8 GB to about 57 MB (roughly 140x). Uniqueness and row count tests now guard the grain, so the build no longer produces such an inefficient result.

### 5. Cross-Database Portability — BigQuery

The weather transformation layer has been extended to support Google BigQuery alongside PostgreSQL, using a shared dbt codebase.

The implementation includes:

- Separate dbt targets: `dev` for PostgreSQL and `bigquery` for Google BigQuery.
- Isolated Python environments with database-specific dbt adapters.
- Dynamic source schema selection based on the active target.
- Reusable Jinja macros for database-specific SQL expressions, including numeric conversions, timestamp arithmetic, hourly truncation, and wind vector calculations.
- Conditional configuration of PostgreSQL-specific indexes.
- Explicit BigQuery schemas for raw weather data.

The following models have been adapted and validated on both platforms:

| Model | Materialization |
|---|---|
| `stg_weather_openmeteo` | View |
| `stg_weather_metar` | View |
| `int_weather_hourly` | Table |

PostgreSQL remains the primary database. The BigQuery implementation uses a manually exported historical subset of raw weather data and operates within BigQuery Sandbox.

The existing Airflow ingestion and monitoring architecture remains unchanged.

Detailed architecture, setup instructions, and validation results are available in the [BigQuery Port documentation](bigquery/README.md).

## Data Quality and Testing

Data quality is checked at two levels: dbt tests on the transformed layers and raw-layer checks in Airflow (see Monitoring). Python unit tests complement these checks by validating ingestion logic independently of the database.

dbt tests cover:

- uniqueness of the grain and of composite keys, and absence of NULLs in key columns;
- value ranges, non-negativity, and no timestamps in the future;
- consistency of aggregated statistics (`min <= median <= max`, `min <= avg <= max`);
- accepted values for model, station, and pollutant fields;
- key coverage between layers and completeness of the primary weather model;
- continuity of the hourly weather series;
- joins that neither duplicate nor lose rows;
- row count of the long air quality model matching the sum of the pollutant staging models.

Custom generic tests are defined in `climate_data_dbt/tests/generic/` and do not require external dbt packages. Some checks are configured with `warn` severity. Freshness thresholds for raw sources are defined in `sources.yml` and are checked with `dbt source freshness`.

To run the tests:

```bash
dbt test --target dev
```

### Cross-Database Validation — PostgreSQL and BigQuery

The portability of the weather transformation layer was validated using a historical dataset covering October 2026 (UTC).

A total of 3,763 raw weather records were transferred from PostgreSQL to BigQuery using explicit schemas. Row counts, composite key uniqueness, timestamp coverage, NULL counts, and selected aggregates were verified across both platforms.

After adapting the shared dbt models, builds were executed independently in both environments:

| Metric | PostgreSQL | BigQuery |
|---|---:|---:|
| Validation scope | Full project | Weather subset |
| Table models | 13 | 1 |
| View models | 2 | 2 |
| Passed data tests | 133 | 32 |
| Failed data tests | 0 | 0 |
| Total successful build nodes | 148 | 35 |

The output of `int_weather_hourly` was then compared at the individual field level using a custom Python validation script.

| Comparison metric | Result |
|---|---:|
| Hourly records | 744 |
| Columns | 32 |
| Compared values | 23,808 |
| Matching values | 23,808 |
| Different values | 0 |
| Different rows | 0 |

**Result:** 100% of the compared values matched after data type normalization, without applying a numeric tolerance.

The validation confirms equivalent transformation results for the tested dataset and successful regression testing of the full PostgreSQL project.

The comparison methodology, reproducibility instructions, and known limitations are documented in the [BigQuery Port — Weather Pipeline](bigquery/README.md).

### Python Unit Tests

The initial test suite (`tests/test_weather_metar.py`) contains 14 test cases for the METAR ingestion logic:

- Time interval splitting, including partial intervals, empty periods, and leap-year boundaries.
- CSV parsing, including empty and invalid responses, missing required columns, and invalid values.
- Data cleaning, including filtering, sorting, and validation of the requested time range.

The tests run without a live PostgreSQL database, an Airflow scheduler, or external data API calls. All 14 cases have passed locally in Docker and in GitHub Actions.

## Continuous Integration (CI)

GitHub Actions runs automated checks on pushes to `main` and pull requests targeting `main`. The workflow (`.github/workflows/python-app.yml`) uses two parallel jobs with separate Python 3.12 environments to avoid dependency conflicts between Airflow and dbt.

| Job | Check | Purpose |
|---|---|---|
| `check-all` | Flake8 (critical checks) | Detect syntax errors and selected critical Python issues |
| `check-all` | Flake8 (code quality) | Report style and complexity issues (currently non-blocking) |
| `check-all` | Docker Compose validation | Validate configuration using placeholder environment values |
| `check-all` | SQLFluff | Lint dbt SQL models using the PostgreSQL dialect and Jinja templating |
| `check-all` | `dbt parse` | Validate dbt project structure and model dependencies without a database connection |
| `python-tests` | Dependency validation | Install Airflow 2.10.5 with official constraints and check dependencies with `pip check` |
| `python-tests` | pytest | Run Python unit tests; fail the job if tests fail or none are collected |

Test dependencies are defined in `requirements-test.txt`, with pytest 8.3.5 installed separately by the workflow. Both jobs run on GitHub-hosted Linux runners.

CI currently validates code, configuration, and selected ingestion logic. It does not execute dbt models or data tests against PostgreSQL, start the full Docker Compose stack, or deploy the application automatically.

## Additional Documentation

- [Findings from weather data](docs/weather_data_findings.md): comparison of weather models with airport observations and notes on METAR data quality.
- [BigQuery Port — Weather Pipeline](bigquery/README.md): cross-database SQL compatibility, environment setup, raw data migration, reproducibility instructions, validation results, and known limitations.

## Project Structure

```text
.
├── .github/workflows/python-app.yml  # CI workflow
├── .flake8                           # Python lint configuration
├── airflow/dags/
│   ├── almaty_air_raw_sync.py
│   ├── almaty_weather_metar_sync.py
│   └── almaty_weather_openmeteo_sync.py
├── climate_data_dbt/
│   ├── .sqlfluff                     # SQL lint configuration
│   ├── dbt_project.yml
│   ├── profiles.yml.example          # PostgreSQL and BigQuery targets
│   ├── macros/
│   │   ├── stg_air_quality_hourly.sql
│   │   └── weather_cross_database.sql
│   ├── models/
│   │   ├── sources.yml
│   │   ├── staging/air_quality/      # 9 pollutant models
│   │   ├── staging/weather/          # Open-Meteo and METAR
│   │   └── intermediate/
│   └── tests/
│       ├── generic/generic_tests.sql # custom generic tests
│       └── *.sql                     # singular tests
├── bigquery/
│   ├── schemas/                      # explicit BigQuery table schemas
│   ├── extraction/                   # PostgreSQL raw data export scripts
│   ├── validation/                   # result export and comparison scripts
│   └── README.md                     # BigQuery portability documentation
├── tests/
│   └── test_weather_metar.py         # Python unit tests
├── docs/                             # supplementary project documentation
├── superset/                         # Superset configuration
├── docker-compose.yaml
├── .env.example
├── environment.yml
├── requirements-test.txt             # isolated Airflow test dependencies
├── requirements-bigquery.txt         # isolated BigQuery dbt dependencies
└── requirements.txt                  # primary project dependencies
```

Local environment files, database credentials, virtual environments, exported datasets, and database backups are excluded from version control.

## How to Run

### 1. Configure and start the environment

Copy `.env.example` to `.env` and fill in the secrets and connection settings required by Airflow and PostgreSQL, including the Airflow Fernet key and secret key.

Most published service ports are bound to `127.0.0.1`. Review the Docker Compose configuration before running the stack on a publicly accessible host.

```bash
docker compose up -d
docker compose ps
```

### 2. Load data

In the Airflow web UI, unpause and trigger the `_init` DAGs once for the historical load, then leave the `_sync` DAGs on their schedule:

- `almaty_air_raw_init`, `almaty_air_raw_sync`
- `almaty_weather_openmeteo_init`, `almaty_weather_openmeteo_sync`
- `almaty_weather_metar_init`, `almaty_weather_metar_sync`

### 3. Configure dbt

Install the PostgreSQL development dependencies in a local Python environment:

```bash
python -m pip install -r requirements.txt
```

Use [`climate_data_dbt/profiles.yml.example`](climate_data_dbt/profiles.yml.example) as a template for your local dbt profile.
Configure the local dbt profile in `~/.dbt/profiles.yml`. If a profile already exists, merge the required settings instead of overwriting unrelated project configurations.

The template defines two targets:

| Target | Platform | Scope |
|---|---|---|
| `dev` (default) | PostgreSQL | Full project |
| `bigquery` | Google BigQuery | Validated weather models |

Configure the PostgreSQL connection parameters to match the database populated by the ingestion pipeline.

If using the containerized PostgreSQL instance, adjust the host, published port, database name, and credentials to match the Docker Compose configuration.

The profile template expects the PostgreSQL password in the `DBT_POSTGRES_PASSWORD` environment variable.

The BigQuery target uses Application Default Credentials and the `BIGQUERY_PROJECT_ID` environment variable.

Both profile targets have been validated using `dbt debug`.

### 4. Run dbt — PostgreSQL

From the `climate_data_dbt/` directory, verify the connection:

```bash
dbt debug --target dev
```

Build models and execute data tests:

```bash
dbt clean
dbt build --target dev
```

To build selected models and their downstream dependencies:

```bash
dbt build --target dev --select staging.air_quality+
dbt build --target dev --select staging.weather+
```

### 5. Run dbt — BigQuery

The BigQuery implementation requires a separate Python environment with dependencies defined in `requirements-bigquery.txt`, Google Cloud authentication, and the historical raw weather subset loaded into BigQuery.

After completing the environment setup and data loading, run the selected weather models from the dbt project directory:

```bash
dbt build --target bigquery \
    --select stg_weather_openmeteo stg_weather_metar int_weather_hourly \
    --indirect-selection cautious
```

Only the selected weather models are supported by the current BigQuery implementation.

For complete setup, data loading, PowerShell commands, and cross-database validation instructions, see the [BigQuery Port documentation](bigquery/README.md).

## Roadmap

**Next**

- Marts layer: hourly mart, daily mart, weather impact mart, rolling 24-hour averages, daily AQI.
- Run dbt from Airflow, including `dbt source freshness`.
- Incremental dbt models and handling of late-arriving and updated source records.
- Notifications on `warn` and `alert` results.
- Extend Python unit tests to Open-Meteo and air quality ingestion; add PostgreSQL integration tests.

**BI**

- Apache Superset dashboards for air quality and climate trends, including a data quality dashboard based on the monitoring schema.

**Technical debt**

- Reduce cyclomatic complexity in the air quality and METAR ingestion DAGs, then make the full Flake8 code quality check blocking.
- Review SQLFluff rule exceptions as the dbt models evolve.

- Drop leftover legacy database objects (`almaty_hourly_weather`, `stg_almaty_weather`) if they still exist.
- Keep a single dependency source (`environment.yml` or `requirements.txt`) and drop `requests-cache` from `_PIP_ADDITIONAL_REQUIREMENTS`.

## Data Sources and Licensing

This project is developed for non-commercial and educational purposes. Source datasets are retrieved by the pipeline at runtime and are not redistributed in this repository.

### Air Quality Data

- **Provider:** [AirData.kz](https://airdata.kz) — Open Air Quality Dataset for Kazakhstan, Global Shapers Almaty Hub.
- **Data repository:** [AirDatakz-OpenData](https://github.com/qazybekb/AirDatakz-OpenData).
- **Licensing terms:** [AirDatakz-OpenData — License](https://github.com/qazybekb/AirDatakz-OpenData/blob/main/README.md#license).
- **License:** [Creative Commons Attribution-NonCommercial 4.0 International (CC BY-NC 4.0)](https://creativecommons.org/licenses/by-nc/4.0/).
- **Upstream sources:** According to the original dataset documentation, upstream source terms (KazHydroMet, OpenAQ, WAQI) also apply.

The source data are filtered, aggregated by geographical cluster and hour, and transformed into analytical datasets.

### Weather Data — Open-Meteo

- **Provider:** [Open-Meteo](https://open-meteo.com/).
- **Data source:** [Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api).
- **Models:** `ecmwf_ifs`, `era5`, `era5_land`.
- **Terms of use:** [Open-Meteo Terms of Service](https://open-meteo.com/en/terms).
- **Data license:** [Creative Commons Attribution 4.0 International (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/).
- **Underlying data providers:** [ECMWF](https://www.ecmwf.int/) and [Copernicus Climate Change Service (C3S)](https://climate.copernicus.eu/).

The free API is used for non-commercial purposes. Source data are processed, transformed and integrated with other data sources. Changes have been made to the original data.

### Airport Weather Observations — METAR

- **Data access provider:** [Iowa Environmental Mesonet (IEM), Iowa State University](https://mesonet.agron.iastate.edu/).
- **Data source:** Historical METAR observations from Almaty International Airport (UAAA).
- **Data archive:** [IEM ASOS/AWOS/METAR Archive](https://mesonet.agron.iastate.edu/request/download.phtml).
- **Dataset documentation:** [IEM Datasets](https://mesonet.agron.iastate.edu/info/datasets/).
- **Data usage status:** Public Domain, according to the IEM usage policy.
- **Terms of use:** [IEM Disclaimer — Usage of IEM Products](https://mesonet1.agron.iastate.edu/disclaimer.php).

Attribution to the Iowa Environmental Mesonet of Iowa State University is appreciated.
The source observations are parsed, validated, cleaned and transformed for integration with hourly weather and air quality data.

## Known Limitations

### Data Usage

- Air quality data are subject to non-commercial use restrictions under CC BY-NC 4.0 and applicable upstream source terms.
- The free Open-Meteo API is used for non-commercial purposes.
- Individual upstream data provider terms have not been independently verified.
- Public redistribution of combined datasets requires a review of applicable source data usage terms.

### BigQuery Implementation

- The BigQuery implementation is a proof of concept for cross-database portability, not a production cloud data pipeline.
- Only three weather models have been adapted and validated on BigQuery.
- Raw data are transferred manually through CSV files. Automated cloud ingestion and Airflow integration with BigQuery are not implemented.
- BigQuery Sandbox imposes storage, query, feature, and data expiration restrictions.
- Exact cross-database result equality has been verified for the selected historical dataset, not for all possible source values.
- BigQuery execution and cross-database validation are not currently integrated into GitHub Actions.

Further technical limitations are described in the [BigQuery Port documentation](bigquery/README.md).
