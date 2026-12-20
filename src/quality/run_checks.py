from __future__ import annotations

import argparse
from dataclasses import dataclass

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src.config import AppConfig, load_config
from src.spark_session import build_spark


@dataclass
class CheckResult:
    name: str
    passed: bool
    details: str


def _path(cfg: AppConfig, table_name: str) -> str:
    return str((cfg.paths.warehouse_path / table_name).resolve())


def _read(spark: SparkSession, path: str):
    return spark.read.format("delta").load(path)


def run_quality_checks(spark: SparkSession, cfg: AppConfig, month: str) -> list[CheckResult]:
    results: list[CheckResult] = []

    silver = _read(spark, _path(cfg, cfg.table("silver", "trips"))).filter(F.col("_batch_month") == month)
    invalid = _read(spark, _path(cfg, cfg.table("silver", "invalid_trips"))).filter(F.col("_batch_month") == month)
    daily = _read(spark, _path(cfg, cfg.table("gold", "daily_trip_metrics"))).filter(F.col("_batch_month") == month)
    payment = _read(spark, _path(cfg, cfg.table("gold", "payment_type_summary"))).filter(F.col("_batch_month") == month)
    zones = _read(spark, _path(cfg, cfg.table("gold", "pickup_zone_performance"))).filter(F.col("_batch_month") == month)

    silver_count = silver.count()
    invalid_count = invalid.count()
    daily_count = daily.count()

    results.append(CheckResult("silver_not_empty", silver_count > 0, f"silver_rows={silver_count}"))
    results.append(CheckResult("invalid_rows_present_or_zero_ok", invalid_count >= 0, f"invalid_rows={invalid_count}"))
    results.append(CheckResult("gold_daily_not_empty", daily_count > 0, f"gold_daily_rows={daily_count}"))

    # Null key checks
    null_keys = silver.filter(
        F.col("trip_key").isNull()
        | F.col("tpep_pickup_datetime").isNull()
        | F.col("tpep_dropoff_datetime").isNull()
        | F.col("pu_location_id").isNull()
        | F.col("do_location_id").isNull()
    ).count()
    results.append(CheckResult("silver_no_null_keys", null_keys == 0, f"null_key_rows={null_keys}"))

    # Duplicate check
    distinct_keys = silver.select("trip_key").distinct().count()
    dupes = silver_count - distinct_keys
    results.append(CheckResult("silver_no_duplicate_trip_keys", dupes == 0, f"duplicate_rows={dupes}"))

    # Value checks
    bad_values = silver.filter(
        (F.col("trip_distance") < 0)
        | (F.col("fare_amount") < 0)
        | (F.col("total_amount") < 0)
        | (F.col("tpep_dropoff_datetime") < F.col("tpep_pickup_datetime"))
    ).count()
    results.append(CheckResult("silver_no_invalid_values", bad_values == 0, f"invalid_value_rows={bad_values}"))

    # Reconciliation: gold daily sum equals silver count
    gold_trip_sum = daily.agg(F.coalesce(F.sum("trip_count"), F.lit(0)).alias("s")).collect()[0]["s"]
    results.append(CheckResult("gold_daily_matches_silver_count", int(gold_trip_sum) == int(silver_count), f"gold_sum={gold_trip_sum} silver={silver_count}"))

    # Payment summary reconciliation
    pay_sum = payment.agg(F.coalesce(F.sum("trip_count"), F.lit(0)).alias("s")).collect()[0]["s"]
    results.append(CheckResult("gold_payment_matches_silver_count", int(pay_sum) == int(silver_count), f"payment_sum={pay_sum} silver={silver_count}"))

    # Zone summary reconciliation
    zone_sum = zones.agg(F.coalesce(F.sum("trip_count"), F.lit(0)).alias("s")).collect()[0]["s"]
    results.append(CheckResult("gold_zone_matches_silver_count", int(zone_sum) == int(silver_count), f"zone_sum={zone_sum} silver={silver_count}"))

    return results


def run_quality(spark: SparkSession, cfg: AppConfig, months: list[str] | None = None) -> None:
    months = months or cfg.months
    all_passed = True
    for month in months:
        print(f"[quality] month={month}")
        results = run_quality_checks(spark, cfg, month)
        for r in results:
            status = "PASS" if r.passed else "FAIL"
            print(f"  [{status}] {r.name} - {r.details}")
            all_passed = all_passed and r.passed
    if not all_passed:
        raise SystemExit(1)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run data quality checks for lakehouse pipeline outputs")
    parser.add_argument("--month", action="append", help="Month to check (YYYY-MM). Can be passed multiple times.")
    args = parser.parse_args()

    cfg = load_config()
    spark = build_spark("lakehouse-quality-checks", cfg)
    try:
        run_quality(spark, cfg, months=args.month or cfg.months)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
