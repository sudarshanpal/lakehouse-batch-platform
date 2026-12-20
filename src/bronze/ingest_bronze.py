from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import AppConfig, load_config
from src.ingestion.download_source import download_month, download_zone_lookup
from src.spark_session import build_spark


def _add_metadata(df: DataFrame, cfg: AppConfig, batch_month: str, source_file: str) -> DataFrame:
    return (
        df.withColumn(cfg.pipeline.get("batch_month_column", "_batch_month"), F.lit(batch_month))
        .withColumn(cfg.pipeline.get("ingest_ts_column", "_ingest_ts"), F.current_timestamp())
        .withColumn(cfg.pipeline.get("source_file_column", "_source_file"), F.lit(source_file))
    )


def _table_path(cfg: AppConfig, table_name: str) -> str:
    return str((cfg.paths.warehouse_path / table_name).resolve())


def _write_delta(df: DataFrame, path: str, mode: str = "overwrite", partition_cols: list[str] | None = None) -> None:
    writer = df.write.format("delta").mode(mode)
    if partition_cols:
        writer = writer.partitionBy(*partition_cols)
    # Local project: keep schema evolution simple for demo
    writer.option("overwriteSchema", "true").save(path)


def ingest_bronze_month(spark: SparkSession, cfg: AppConfig, month: str, download: bool = True) -> dict[str, int]:
    if download:
        local_file = download_month(cfg, month)
    else:
        local_file = cfg.paths.raw_path / f"yellow_tripdata_{month}.parquet"
        if not local_file.exists():
            raise FileNotFoundError(f"Raw file not found for month {month}: {local_file}")

    df = spark.read.parquet(str(local_file))
    df = _add_metadata(df, cfg, month, local_file.name)

    table_name = cfg.table("bronze", "trips")
    table_path = _table_path(cfg, table_name)
    batch_col = cfg.pipeline.get("batch_month_column", "_batch_month")

    # Idempotent per-month load: replace only the target month partition.
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"{batch_col} = '{month}'")
        .option("overwriteSchema", "true")
        .partitionBy(batch_col)
        .save(table_path)
    )

    count = df.count()
    print(f"[bronze] wrote {count} rows to {table_name} ({table_path}) for month={month}")
    return {"rows": count}


def ingest_zone_lookup(spark: SparkSession, cfg: AppConfig, download: bool = True) -> dict[str, int]:
    if download:
        local_file = download_zone_lookup(cfg)
    else:
        local_file = cfg.paths.raw_path / "taxi_zone_lookup.csv"
        if not local_file.exists():
            raise FileNotFoundError(f"Zone lookup file not found: {local_file}")

    df = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(local_file))
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.lit(local_file.name))
    )

    table_name = cfg.table("bronze", "zone_lookup")
    table_path = _table_path(cfg, table_name)
    _write_delta(df, table_path, mode="overwrite")
    count = df.count()
    print(f"[bronze] wrote {count} rows to {table_name} ({table_path})")
    return {"rows": count}


def run_bronze(spark: SparkSession, cfg: AppConfig, months: list[str] | None = None, download: bool = True) -> None:
    months = months or cfg.months
    for month in months:
        ingest_bronze_month(spark, cfg, month, download=download)
    ingest_zone_lookup(spark, cfg, download=download)


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest NYC taxi raw data into Bronze Delta tables")
    parser.add_argument("--month", action="append", help="Month to ingest (YYYY-MM). Can be passed multiple times.")
    parser.add_argument("--skip-download", action="store_true", help="Use already downloaded local files")
    args = parser.parse_args()

    cfg = load_config()
    spark = build_spark("lakehouse-bronze-ingest", cfg)
    try:
        run_bronze(spark, cfg, months=args.month or cfg.months, download=not args.skip_download)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
