# End-to-End Lakehouse Batch Platform (Local)

A local, reproducible batch data lakehouse project using a **Bronze → Silver → Gold (medallion)** architecture.

## Architecture

```mermaid
flowchart LR
    A["NYC TLC Public Data<br/>Yellow Taxi Parquet + Zone Lookup CSV"] --> B["Ingestion<br/>src/ingestion/download_source.py<br/>Download monthly files"]

    B --> C[("data/raw/nyc_taxi")]
    C --> D["Bronze Layer<br/>src/bronze/ingest_bronze.py<br/>Raw + metadata: _batch_month, _ingest_ts, _source_file"]

    D --> E[("Delta: bronze_yellow_taxi_trips")]
    D --> F[("Delta: bronze_taxi_zone_lookup")]

    E --> G["Silver Layer<br/>src/silver/transform_silver.py<br/>Type cast, validate, dedupe, split invalid rows"]
    F --> H["Gold Layer<br/>src/gold/build_gold.py<br/>Joins + business aggregations"]
    G --> H

    G --> I[("Delta: silver_yellow_taxi_trips")]
    G --> J[("Delta: silver_yellow_taxi_trips_invalid")]

    H --> K[("Delta: gold_daily_trip_metrics")]
    H --> L[("Delta: gold_payment_type_summary")]
    H --> M[("Delta: gold_pickup_zone_performance")]
    H --> N[("Delta: gold_data_quality_summary")]

    I --> O["Quality Checks<br/>src/quality/run_checks.py<br/>Nulls, duplicates, ranges, reconciliation"]
    J --> O
    K --> O
    L --> O
    M --> O
    N --> O

    K --> P["Consumers / Query Engines<br/>DuckDB delta_scan, PySpark, BI tools"]
    L --> P
    M --> P
    N --> P
    I --> P
```

More details: [`docs/architecture.md`](docs/architecture.md)

## Step 2 decisions (implemented)

### Table format
- **Chosen:** Delta Lake (`delta-spark==4.0.1` with `pyspark==4.0.2`)
- **Why:** Best fit for medallion/Databricks-style workflows, supports ACID tables, schema evolution, upserts/merges, and easy local development.

### Dataset (batch)
- **Source:** NYC TLC Yellow Taxi trip data (monthly Parquet)
  - Trips: `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_YYYY-MM.parquet`
  - Zone lookup: `https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv`
- **Initial batch scope:** `2024-01`, `2024-02` (configured in `conf/pipeline.yml`)

### Use case / KPIs (Gold layer)
1. Daily trips and total revenue
2. Average fare, tip, and trip distance by day
3. Revenue/trips by payment type
4. Top pickup zones by trip volume/revenue
5. Data quality metrics (% invalid/duplicate records, batch row counts)

### Medallion tables (planned)
- **Bronze:** `bronze_yellow_taxi_trips`, `bronze_taxi_zone_lookup` (raw + ingest metadata)
- **Silver:** `silver_yellow_taxi_trips`, `silver_yellow_taxi_trips_invalid` (cleaned, typed, deduped)
- **Gold:** `gold_daily_trip_metrics`, `gold_payment_type_summary`, `gold_pickup_zone_performance`, `gold_data_quality_summary`

## Project layout
- `conf/pipeline.yml` - pipeline configuration (sources, months, paths, table names)
- `src/ingestion/` - source download
- `src/bronze/` - raw ingestion
- `src/silver/` - cleaning/conformance
- `src/gold/` - business marts
- `src/quality/` - data quality checks
- `src/pipeline.py` - pipeline entrypoint/orchestration

## Setup
```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

> Recommended Java version for PySpark: **Java 17**.
