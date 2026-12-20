from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv


def _project_root() -> Path:
    # src/config.py -> project root
    return Path(__file__).resolve().parents[1]


def _resolve_path(base_dir: Path, value: str | Path) -> Path:
    path = Path(value)
    if not path.is_absolute():
        path = (base_dir / path).resolve()
    return path


@dataclass(frozen=True)
class Paths:
    root: Path
    config_file: Path
    data_path: Path
    raw_path: Path
    warehouse_path: Path


@dataclass(frozen=True)
class AppConfig:
    raw: dict[str, Any]
    paths: Paths
    environment: str
    table_format: str

    @property
    def source(self) -> dict[str, Any]:
        return self.raw.get("source", {})

    @property
    def tables(self) -> dict[str, Any]:
        return self.raw.get("tables", {})

    @property
    def pipeline(self) -> dict[str, Any]:
        return self.raw.get("pipeline", {})

    @property
    def months(self) -> list[str]:
        months = self.source.get("months", [])
        if not isinstance(months, list) or not months:
            raise ValueError("conf/pipeline.yml must define source.months as a non-empty list")
        return [str(m) for m in months]

    def table(self, layer: str, name: str) -> str:
        layer_tables = self.tables.get(layer, {})
        if name not in layer_tables:
            raise KeyError(f"Table config not found: tables.{layer}.{name}")
        return str(layer_tables[name])


def load_config(config_path: str | Path | None = None) -> AppConfig:
    """Load pipeline config from YAML and resolve local paths.

    Resolution order for config path:
    1) explicit `config_path` argument
    2) PIPELINE_CONFIG env var
    3) <project_root>/conf/pipeline.yml
    """
    root = _project_root()
    load_dotenv(root / ".env")

    config_file = config_path or os.getenv("PIPELINE_CONFIG") or (root / "conf" / "pipeline.yml")
    config_file = _resolve_path(root, config_file)

    if not config_file.exists():
        raise FileNotFoundError(f"Pipeline config not found: {config_file}")

    with config_file.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}

    storage = raw.get("storage", {})
    project = raw.get("project", {})

    data_path = _resolve_path(root, os.getenv("DATA_PATH") or storage.get("data_path", "./data"))
    raw_path = _resolve_path(root, storage.get("raw_path", data_path / "raw" / "nyc_taxi"))
    warehouse_path = _resolve_path(root, os.getenv("WAREHOUSE_PATH") or storage.get("warehouse_path", "./warehouse"))

    # Ensure local directories exist
    data_path.mkdir(parents=True, exist_ok=True)
    raw_path.mkdir(parents=True, exist_ok=True)
    warehouse_path.mkdir(parents=True, exist_ok=True)

    paths = Paths(
        root=root,
        config_file=config_file,
        data_path=data_path,
        raw_path=raw_path,
        warehouse_path=warehouse_path,
    )

    return AppConfig(
        raw=raw,
        paths=paths,
        environment=str(os.getenv("PIPELINE_ENV") or project.get("environment", "local")),
        table_format=str(storage.get("table_format", "delta")).lower(),
    )
