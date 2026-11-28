"""Download NYC TLC Yellow Taxi parquet files and the taxi zone lookup."""

from __future__ import annotations

import logging
import shutil
import urllib.request
from pathlib import Path

from simulator.reader import ensure_sorted

log = logging.getLogger(__name__)

BASE_URL = "https://d37ci6vzurychx.cloudfront.net"
ZONES_FILE = "taxi_zone_lookup.csv"


def trips_file(month: str) -> str:
    return f"yellow_tripdata_{month}.parquet"


def _fetch(url: str, dest: Path) -> None:
    if dest.exists():
        log.info("Skip %s (already exists)", dest.name)
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    log.info("Downloading %s", url)
    req = urllib.request.Request(url, headers={"User-Agent": "nyc-taxi-simulator"})
    with urllib.request.urlopen(req, timeout=60) as resp, tmp.open("wb") as out:
        shutil.copyfileobj(resp, out, length=1 << 20)
    # Rename only after a complete download, so partial files are never used
    tmp.rename(dest)
    log.info("Saved %s (%.1f MB)", dest, dest.stat().st_size / 1e6)


def ensure_zones(raw_dir: Path) -> Path:
    dest = raw_dir / ZONES_FILE
    _fetch(f"{BASE_URL}/misc/{ZONES_FILE}", dest)
    return dest


def ensure_trips(raw_dir: Path, month: str) -> Path:
    dest = raw_dir / trips_file(month)
    _fetch(f"{BASE_URL}/trip-data/{trips_file(month)}", dest)
    return dest


def download_all(raw_dir: Path, months: list[str]) -> None:
    ensure_zones(raw_dir)
    for month in months:
        # Sort right after downloading, in this short-lived process: the memory peak of
        # sorting a whole month is released before the long-running replay starts
        ensure_sorted(ensure_trips(raw_dir, month), month)
