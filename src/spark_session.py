from __future__ import annotations

from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from src.config import AppConfig, load_config


def _abs_path(path: Path) -> str:
    # Spark/Hadoop on local FS is happiest with absolute paths.
    return str(path.resolve())


def build_spark(app_name: str = "lakehouse-batch-local", config: AppConfig | None = None) -> SparkSession:
    """Create a local SparkSession configured for Delta Lake.

    Uses a local filesystem warehouse under `config.paths.warehouse_path`.
    """
    cfg = config or load_config()

    if cfg.table_format != "delta":
        raise ValueError(
            f"Unsupported table_format '{cfg.table_format}'. This local setup is configured for Delta Lake."
        )

    warehouse_dir = _abs_path(cfg.paths.warehouse_path)

    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        # Delta Lake configs
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Local warehouse / filesystem
        .config("spark.sql.warehouse.dir", warehouse_dir)
        .config("spark.sql.shuffle.partitions", "8")
        # Reasonable local defaults
        .config("spark.driver.memory", "4g")
        .config("spark.sql.session.timeZone", "UTC")
    )

    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def get_spark(app_name: str = "lakehouse-batch-local") -> SparkSession:
    """Convenience wrapper that loads config then builds Spark."""
    return build_spark(app_name=app_name, config=load_config())
