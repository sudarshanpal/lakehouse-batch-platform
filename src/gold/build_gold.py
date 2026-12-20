from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import AppConfig, load_config
from src.spark_session import build_spark


def _table_path(cfg: AppConfig, table_name: str) -> str:
    return str((cfg.paths.warehouse_path / table_name).resolve())


def _read_delta(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)


def _write_month_partition(df: DataFrame, path: str, month: str, partition_col: str = "_batch_month") -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"{partition_col} = '{month}'")
        .option("overwriteSchema", "true")
        .partitionBy(partition_col)
        .save(path)
    )


def _payment_type_name(col: F.Column) -> F.Column:
    return (
        F.when(col == 1, F.lit("Credit card"))
        .when(col == 2, F.lit("Cash"))
        .when(col == 3, F.lit("No charge"))
        .when(col == 4, F.lit("Dispute"))
        .when(col == 5, F.lit("Unknown"))
        .when(col == 6, F.lit("Voided trip"))
        .otherwise(F.lit("Other/Unknown"))
    )


def build_gold_for_month(spark: SparkSession, cfg: AppConfig, month: str) -> dict[str, int]:
    silver_path = _table_path(cfg, cfg.table("silver", "trips"))
    invalid_path = _table_path(cfg, cfg.table("silver", "invalid_trips"))
    zone_path = _table_path(cfg, cfg.table("bronze", "zone_lookup"))

    trips = _read_delta(spark, silver_path).filter(F.col("_batch_month") == month)
    invalid = _read_delta(spark, invalid_path).filter(F.col("_batch_month") == month)
    zones = _read_delta(spark, zone_path)

    # Ensure consistent types/cols
    trips = trips.withColumn("pickup_date", F.to_date("tpep_pickup_datetime")).withColumn("_batch_month", F.lit(month))

    # 1) Daily metrics
    daily = (
        trips.groupBy("_batch_month", "pickup_date")
        .agg(
            F.count(F.lit(1)).alias("trip_count"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare_amount"),
            F.round(F.avg("tip_amount"), 2).alias("avg_tip_amount"),
            F.round(F.avg("trip_distance"), 3).alias("avg_trip_distance"),
            F.round(F.avg("trip_duration_minutes"), 2).alias("avg_trip_duration_minutes"),
        )
        .withColumn("_gold_processed_ts", F.current_timestamp())
    )

    # 2) Payment type summary
    payment = (
        trips.groupBy("_batch_month", "payment_type")
        .agg(
            F.count(F.lit(1)).alias("trip_count"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("total_amount"), 2).alias("avg_total_amount"),
            F.round(F.avg("tip_amount"), 2).alias("avg_tip_amount"),
        )
        .withColumn("payment_type_name", _payment_type_name(F.col("payment_type")))
        .select(
            "_batch_month",
            "payment_type",
            "payment_type_name",
            "trip_count",
            "total_revenue",
            "avg_total_amount",
            "avg_tip_amount",
        )
        .withColumn("_gold_processed_ts", F.current_timestamp())
    )

    # 3) Pickup zone performance (top zones by trips/revenue)
    pickup_zones = zones.select(
        F.col("LocationID").cast("int").alias("pu_location_id"),
        F.col("Borough").alias("pickup_borough"),
        F.col("Zone").alias("pickup_zone"),
        F.col("service_zone").alias("pickup_service_zone"),
    )
    zone_perf = (
        trips.groupBy("_batch_month", "pu_location_id")
        .agg(
            F.count(F.lit(1)).alias("trip_count"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("trip_distance"), 3).alias("avg_trip_distance"),
        )
        .join(pickup_zones, on="pu_location_id", how="left")
        .withColumn("_gold_processed_ts", F.current_timestamp())
        .select(
            "_batch_month",
            "pu_location_id",
            "pickup_borough",
            "pickup_zone",
            "pickup_service_zone",
            "trip_count",
            "total_revenue",
            "avg_trip_distance",
            "_gold_processed_ts",
        )
    )

    # 4) Data quality / batch summary
    silver_count = trips.count()
    invalid_count = invalid.count()
    source_count = silver_count + invalid_count
    dq = spark.createDataFrame(
        [
            {
                "_batch_month": month,
                "source_row_count": int(source_count),
                "valid_row_count": int(silver_count),
                "invalid_row_count": int(invalid_count),
                "invalid_row_pct": float(round((invalid_count / source_count * 100.0), 4)) if source_count else 0.0,
            }
        ]
    ).withColumn("_gold_processed_ts", F.current_timestamp())

    outputs = {
        cfg.table("gold", "daily_trip_metrics"): daily,
        cfg.table("gold", "payment_type_summary"): payment,
        cfg.table("gold", "pickup_zone_performance"): zone_perf,
        cfg.table("gold", "data_quality_summary"): dq,
    }

    row_counts: dict[str, int] = {}
    for table_name, df in outputs.items():
        path = _table_path(cfg, table_name)
        _write_month_partition(df, path, month)
        c = df.count()
        row_counts[table_name] = c
        print(f"[gold] wrote {c} rows to {table_name} ({path}) for month={month}")

    return row_counts


def run_gold(spark: SparkSession, cfg: AppConfig, months: list[str] | None = None) -> None:
    months = months or cfg.months
    for month in months:
        build_gold_for_month(spark, cfg, month)


def main() -> None:
    parser = argparse.ArgumentParser(description="Build Gold Delta tables from Silver data")
    parser.add_argument("--month", action="append", help="Month to process (YYYY-MM). Can be passed multiple times.")
    args = parser.parse_args()

    cfg = load_config()
    spark = build_spark("lakehouse-gold-build", cfg)
    try:
        run_gold(spark, cfg, months=args.month or cfg.months)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
