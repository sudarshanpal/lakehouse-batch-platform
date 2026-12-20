from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.config import AppConfig, load_config
from src.spark_session import build_spark


def _table_path(cfg: AppConfig, table_name: str) -> str:
    return str((cfg.paths.warehouse_path / table_name).resolve())


def _has_col(df: DataFrame, name: str) -> bool:
    return name in df.columns


def _col_or_null(df: DataFrame, name: str, alias: str | None = None) -> F.Column:
    out_name = alias or name
    if _has_col(df, name):
        return F.col(name).alias(out_name)
    return F.lit(None).cast(T.StringType()).alias(out_name)


def _normalize_columns(df: DataFrame) -> DataFrame:
    # NYC files have minor schema/name variations across periods.
    airport_fee_col = None
    if _has_col(df, "Airport_fee"):
        airport_fee_col = F.col("Airport_fee")
    elif _has_col(df, "airport_fee"):
        airport_fee_col = F.col("airport_fee")
    else:
        airport_fee_col = F.lit(None).cast("double")

    selected = df.select(
        F.col("VendorID").cast("int").alias("vendor_id") if _has_col(df, "VendorID") else F.lit(None).cast("int").alias("vendor_id"),
        F.col("tpep_pickup_datetime").cast("timestamp").alias("tpep_pickup_datetime")
        if _has_col(df, "tpep_pickup_datetime")
        else F.lit(None).cast("timestamp").alias("tpep_pickup_datetime"),
        F.col("tpep_dropoff_datetime").cast("timestamp").alias("tpep_dropoff_datetime")
        if _has_col(df, "tpep_dropoff_datetime")
        else F.lit(None).cast("timestamp").alias("tpep_dropoff_datetime"),
        F.col("passenger_count").cast("double").alias("passenger_count")
        if _has_col(df, "passenger_count")
        else F.lit(None).cast("double").alias("passenger_count"),
        F.col("trip_distance").cast("double").alias("trip_distance")
        if _has_col(df, "trip_distance")
        else F.lit(None).cast("double").alias("trip_distance"),
        F.col("RatecodeID").cast("double").alias("ratecode_id")
        if _has_col(df, "RatecodeID")
        else F.lit(None).cast("double").alias("ratecode_id"),
        F.col("store_and_fwd_flag").cast("string").alias("store_and_fwd_flag")
        if _has_col(df, "store_and_fwd_flag")
        else F.lit(None).cast("string").alias("store_and_fwd_flag"),
        F.col("PULocationID").cast("int").alias("pu_location_id")
        if _has_col(df, "PULocationID")
        else F.lit(None).cast("int").alias("pu_location_id"),
        F.col("DOLocationID").cast("int").alias("do_location_id")
        if _has_col(df, "DOLocationID")
        else F.lit(None).cast("int").alias("do_location_id"),
        F.col("payment_type").cast("int").alias("payment_type")
        if _has_col(df, "payment_type")
        else F.lit(None).cast("int").alias("payment_type"),
        F.col("fare_amount").cast("double").alias("fare_amount")
        if _has_col(df, "fare_amount")
        else F.lit(None).cast("double").alias("fare_amount"),
        F.col("extra").cast("double").alias("extra") if _has_col(df, "extra") else F.lit(None).cast("double").alias("extra"),
        F.col("mta_tax").cast("double").alias("mta_tax")
        if _has_col(df, "mta_tax")
        else F.lit(None).cast("double").alias("mta_tax"),
        F.col("tip_amount").cast("double").alias("tip_amount")
        if _has_col(df, "tip_amount")
        else F.lit(None).cast("double").alias("tip_amount"),
        F.col("tolls_amount").cast("double").alias("tolls_amount")
        if _has_col(df, "tolls_amount")
        else F.lit(None).cast("double").alias("tolls_amount"),
        F.col("improvement_surcharge").cast("double").alias("improvement_surcharge")
        if _has_col(df, "improvement_surcharge")
        else F.lit(None).cast("double").alias("improvement_surcharge"),
        F.col("total_amount").cast("double").alias("total_amount")
        if _has_col(df, "total_amount")
        else F.lit(None).cast("double").alias("total_amount"),
        F.col("congestion_surcharge").cast("double").alias("congestion_surcharge")
        if _has_col(df, "congestion_surcharge")
        else F.lit(None).cast("double").alias("congestion_surcharge"),
        airport_fee_col.cast("double").alias("airport_fee"),
        F.col("_batch_month").cast("string").alias("_batch_month"),
        F.col("_ingest_ts").cast("timestamp").alias("_ingest_ts"),
        F.col("_source_file").cast("string").alias("_source_file"),
    )

    return (
        selected.withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
        .withColumn("pickup_month", F.date_format("tpep_pickup_datetime", "yyyy-MM"))
        .withColumn("trip_duration_minutes", (F.col("tpep_dropoff_datetime").cast("long") - F.col("tpep_pickup_datetime").cast("long")) / F.lit(60.0))
    )


def _validation_columns(df: DataFrame) -> DataFrame:
    conditions = [
        (F.col("tpep_pickup_datetime").isNull() | F.col("tpep_dropoff_datetime").isNull(), "null_pickup_or_dropoff"),
        (F.col("pu_location_id").isNull() | F.col("do_location_id").isNull(), "null_location_id"),
        (F.col("tpep_dropoff_datetime") < F.col("tpep_pickup_datetime"), "dropoff_before_pickup"),
        (F.col("trip_distance") < 0, "negative_trip_distance"),
        (F.col("fare_amount") < 0, "negative_fare_amount"),
        (F.col("total_amount") < 0, "negative_total_amount"),
        (F.col("passenger_count") < 0, "negative_passenger_count"),
    ]

    reasons = F.array(*[F.when(cond, F.lit(reason)) for cond, reason in conditions])
    reasons = F.filter(reasons, lambda x: x.isNotNull())
    return df.withColumn("dq_error_reasons", reasons).withColumn("is_valid", F.size(F.col("dq_error_reasons")) == 0)


def _with_trip_key(df: DataFrame) -> DataFrame:
    key_cols = [
        "vendor_id",
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
        "pu_location_id",
        "do_location_id",
        "passenger_count",
        "trip_distance",
        "payment_type",
        "fare_amount",
        "total_amount",
        "_batch_month",
    ]
    return df.withColumn("trip_key", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("null")) for c in key_cols]), 256))


def transform_silver_month(spark: SparkSession, cfg: AppConfig, month: str) -> dict[str, int]:
    bronze_path = _table_path(cfg, cfg.table("bronze", "trips"))
    bronze_df = spark.read.format("delta").load(bronze_path).filter(F.col("_batch_month") == month)

    normalized = _normalize_columns(bronze_df)
    validated = _validation_columns(normalized).withColumn("_silver_processed_ts", F.current_timestamp())
    keyed = _with_trip_key(validated)

    invalid_df = keyed.filter(~F.col("is_valid")).withColumn("dq_error_reason", F.concat_ws(",", F.col("dq_error_reasons")))
    valid_df = (
        keyed.filter(F.col("is_valid"))
        .drop("dq_error_reasons", "is_valid")
        .dropDuplicates(["trip_key"])
    )

    # Keep invalid rows for inspection; also drop duplicates by trip_key+reason to avoid noise.
    invalid_df = invalid_df.drop("is_valid").dropDuplicates(["trip_key", "dq_error_reason"])

    silver_table = cfg.table("silver", "trips")
    invalid_table = cfg.table("silver", "invalid_trips")
    silver_path = _table_path(cfg, silver_table)
    invalid_path = _table_path(cfg, invalid_table)
    batch_col = "_batch_month"

    (
        valid_df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"{batch_col} = '{month}'")
        .option("overwriteSchema", "true")
        .partitionBy(batch_col)
        .save(silver_path)
    )

    (
        invalid_df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"{batch_col} = '{month}'")
        .option("overwriteSchema", "true")
        .partitionBy(batch_col)
        .save(invalid_path)
    )

    source_count = bronze_df.count()
    valid_count = valid_df.count()
    invalid_count = invalid_df.count()

    print(
        f"[silver] month={month} source={source_count} valid={valid_count} invalid={invalid_count} "
        f"-> {silver_table} ({silver_path}), {invalid_table} ({invalid_path})"
    )
    return {"source": source_count, "valid": valid_count, "invalid": invalid_count}


def run_silver(spark: SparkSession, cfg: AppConfig, months: list[str] | None = None) -> None:
    months = months or cfg.months
    for month in months:
        transform_silver_month(spark, cfg, month)


def main() -> None:
    parser = argparse.ArgumentParser(description="Transform Bronze NYC taxi data into Silver Delta tables")
    parser.add_argument("--month", action="append", help="Month to process (YYYY-MM). Can be passed multiple times.")
    args = parser.parse_args()

    cfg = load_config()
    spark = build_spark("lakehouse-silver-transform", cfg)
    try:
        run_silver(spark, cfg, months=args.month or cfg.months)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
