# Architecture

## Overview
This project implements a **local batch lakehouse** using the **medallion architecture** pattern (Bronze → Silver → Gold). It ingests public NYC Taxi data in monthly batches, stores datasets as **Delta Lake** tables on local disk, applies data quality rules, and publishes business-ready metrics for analytics.

## Architecture Diagram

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

## Layer Responsibilities

| Layer | Purpose | Key Outputs |
|---|---|---|
| **Raw Landing** | Download source files locally for reproducible batch runs | `data/raw/nyc_taxi/*.parquet`, zone lookup CSV |
| **Bronze** | Ingest raw data with minimal transformation and lineage metadata | `bronze_yellow_taxi_trips`, `bronze_taxi_zone_lookup` |
| **Silver** | Clean, standardize, validate, and deduplicate records | `silver_yellow_taxi_trips`, `silver_yellow_taxi_trips_invalid` |
| **Gold** | Produce analytics-ready business metrics and DQ summaries | Daily metrics, payment summary, pickup zone performance, DQ summary |

## Design Highlights
- **Batch-by-month processing** using `_batch_month` for traceability and replay.
- **Idempotent writes** per batch partition (`replaceWhere`) to support safe reruns.
- **Delta Lake storage** for ACID table semantics and schema evolution support.
- **Data quality gates** including validation rules, quarantine of invalid rows, and reconciliation checks.
- **Local-first design** for easy GitHub demo; can be extended to cloud (ADF/Databricks/ADLS) later.
