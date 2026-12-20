# End-to-End Lakehouse Batch Platform (Local)

A local, reproducible batch data lakehouse project using a **Bronze → Silver → Gold (medallion)** architecture.

## Architecture

```mermaid
flowchart TB
    subgraph SRC["Source (Public Dataset)"]
        A["NYC TLC Yellow Taxi Trips<br/>Monthly Parquet files"]
        B["Taxi Zone Lookup<br/>CSV reference data"]
    end

    subgraph ORCH["Orchestration"]
        P["Pipeline Runner<br/>src/pipeline.py<br/>Batch-by-month execution • Idempotent reruns"]
        CFG["Config<br/>conf/pipeline.yml + .env"]
    end

    subgraph ING["Ingestion / Raw Landing"]
        I["Download Source Data<br/>src/ingestion/download_source.py"]
        R[("Local Raw Zone<br/>data/raw/nyc_taxi/")]
    end

    subgraph BRONZE["Bronze Layer (Raw + Metadata)"]
        BR["Bronze Ingest<br/>src/bronze/ingest_bronze.py<br/>Schema-on-read • Metadata columns<br/>_batch_month, _ingest_ts, _source_file"]
        BT[("Delta Table<br/>bronze_yellow_taxi_trips")]
        BZ[("Delta Table<br/>bronze_taxi_zone_lookup")]
    end

    subgraph SILVER["Silver Layer (Cleaned & Conformed)"]
        SV["Silver Transform<br/>src/silver/transform_silver.py<br/>Type casting • Validation • Deduplication"]
        ST[("Delta Table<br/>silver_yellow_taxi_trips")]
        SQ[("Delta Table<br/>silver_yellow_taxi_trips_invalid<br/>Quarantine / DQ rejects")]
    end

    subgraph GOLD["Gold Layer (Business Marts)"]
        GD["Gold Build<br/>src/gold/build_gold.py<br/>Aggregations • Business metrics • Zone join"]
        G1[("Delta Table<br/>gold_daily_trip_metrics")]
        G2[("Delta Table<br/>gold_payment_type_summary")]
        G3[("Delta Table<br/>gold_pickup_zone_performance")]
        G4[("Delta Table<br/>gold_data_quality_summary")]
    end

    subgraph DQ["Data Quality"]
        QC["Quality Checks<br/>src/quality/run_checks.py<br/>Row counts • Null keys • Duplicates<br/>Range checks • Gold/Silver reconciliation"]
    end

    subgraph SERVE["Consumption / Analytics"]
        C1["DuckDB SQL<br/>delta_scan()"]
        C2["PySpark / Spark SQL"]
        C3["BI / SQL Clients<br/>(via export to RDBMS if needed)"]
    end

    A --> I
    B --> I
    CFG -.-> P
    P --> I
    P --> BR
    P --> SV
    P --> GD
    P --> QC

    I --> R
    R --> BR
    BR --> BT
    BR --> BZ

    BT --> SV
    SV --> ST
    SV --> SQ

    ST --> GD
    BZ --> GD
    GD --> G1
    GD --> G2
    GD --> G3
    GD --> G4

    ST --> QC
    SQ --> QC
    G1 --> QC
    G2 --> QC
    G3 --> QC
    G4 --> QC

    ST --> C1
    G1 --> C1
    G2 --> C1
    G3 --> C1
    G4 --> C1
    ST --> C2
    G1 --> C2
    G2 --> C3
    G4 --> C3
```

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
