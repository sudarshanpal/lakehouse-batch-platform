from __future__ import annotations

import argparse

from src.bronze.ingest_bronze import run_bronze
from src.config import load_config
from src.gold.build_gold import run_gold
from src.quality.run_checks import run_quality
from src.silver.transform_silver import run_silver
from src.spark_session import build_spark


def run_pipeline(months: list[str], layer: str = "all", download: bool = True) -> None:
    cfg = load_config()
    spark = build_spark("lakehouse-batch-pipeline", cfg)
    try:
        if layer in {"bronze", "all"}:
            run_bronze(spark, cfg, months=months, download=download)

        if layer in {"silver", "all"}:
            run_silver(spark, cfg, months=months)

        if layer in {"gold", "all"}:
            run_gold(spark, cfg, months=months)

        if layer in {"quality", "all"}:
            run_quality(spark, cfg, months=months)

        print(f"[done] pipeline completed for months={months} layer={layer}")
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Run local lakehouse batch pipeline")
    parser.add_argument("--month", action="append", help="Batch month (YYYY-MM). Can be passed multiple times.")
    parser.add_argument(
        "--layer",
        choices=["bronze", "silver", "gold", "quality", "all"],
        default="all",
        help="Pipeline layer to run (default: all)",
    )
    parser.add_argument("--skip-download", action="store_true", help="Use existing local raw files")
    args = parser.parse_args()

    cfg = load_config()
    months = args.month or cfg.months
    run_pipeline(months=months, layer=args.layer, download=not args.skip_download)


if __name__ == "__main__":
    main()
