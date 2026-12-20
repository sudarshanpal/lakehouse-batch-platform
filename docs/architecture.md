# Architecture (Local Batch Lakehouse)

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

    subgraph Local_Storage["Local Storage"]
      C
      W[("warehouse/ - Delta tables")]
      E
      F
      I
      J
      K
      L
      M
      N
    end

    D -. "writes Delta" .-> W
    G -. "writes Delta" .-> W
    H -. "writes Delta" .-> W
```

## Notes
- **Pipeline style:** Batch processing by month (`_batch_month`), idempotent rewrites per batch partition (`replaceWhere`).
- **Storage:** Local filesystem (`data/` for raw files, `warehouse/` for Delta tables).
- **Processing:** PySpark + Delta Lake.
- **Data quality:** Validation rules in Silver + reconciliation checks in the quality layer.
