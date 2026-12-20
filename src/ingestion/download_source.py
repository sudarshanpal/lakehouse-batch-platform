from __future__ import annotations

import argparse
from pathlib import Path

import requests

from src.config import AppConfig, load_config


def _download_file(url: str, dest: Path, timeout: int = 120) -> Path:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and dest.stat().st_size > 0:
        print(f"[skip] already exists: {dest}")
        return dest

    tmp = dest.with_suffix(dest.suffix + ".tmp")
    print(f"[download] {url}")
    with requests.get(url, stream=True, timeout=timeout) as resp:
        resp.raise_for_status()
        with tmp.open("wb") as f:
            for chunk in resp.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    f.write(chunk)
    tmp.replace(dest)
    print(f"[saved] {dest} ({dest.stat().st_size / (1024 * 1024):.1f} MB)")
    return dest


def month_to_trip_url(cfg: AppConfig, month: str) -> str:
    src = cfg.source
    base = str(src["trip_data_base_url"]).rstrip("/")
    prefix = str(src.get("trip_data_file_prefix", "yellow_tripdata"))
    return f"{base}/{prefix}_{month}.parquet"


def download_month(cfg: AppConfig, month: str) -> Path:
    url = month_to_trip_url(cfg, month)
    dest = cfg.paths.raw_path / f"yellow_tripdata_{month}.parquet"
    return _download_file(url, dest)


def download_zone_lookup(cfg: AppConfig) -> Path:
    url = str(cfg.source["zone_lookup_url"])
    dest = cfg.paths.raw_path / "taxi_zone_lookup.csv"
    return _download_file(url, dest)


def download_sources(cfg: AppConfig, months: list[str] | None = None, include_zone_lookup: bool = True) -> list[Path]:
    months = months or cfg.months
    downloaded: list[Path] = []
    for month in months:
        downloaded.append(download_month(cfg, month))
    if include_zone_lookup:
        downloaded.append(download_zone_lookup(cfg))
    return downloaded


def main() -> None:
    parser = argparse.ArgumentParser(description="Download NYC taxi source files for the local lakehouse pipeline")
    parser.add_argument("--month", action="append", help="Month to download (YYYY-MM). Can be passed multiple times.")
    parser.add_argument("--skip-zone-lookup", action="store_true", help="Skip downloading taxi zone lookup CSV")
    args = parser.parse_args()

    cfg = load_config()
    months = args.month or cfg.months
    download_sources(cfg, months=months, include_zone_lookup=not args.skip_zone_lookup)


if __name__ == "__main__":
    main()
