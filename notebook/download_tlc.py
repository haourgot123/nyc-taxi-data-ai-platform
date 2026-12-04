#!/usr/bin/env python3
"""Download NYC TLC Yellow Taxi trip files (one Parquet file per month) + zone lookup.

Usage (from the repo root, standard library only):
  python3 notebook/download_tlc.py                    # 2025-01 .. latest published month
  python3 notebook/download_tlc.py --start 2025-06 --end 2025-12
  python3 notebook/download_tlc.py --dry-run          # only show what would be downloaded

Files land in data/raw/ (gitignored). The simulator reads the same folder, so a month
downloaded here is not fetched again when the simulator replays it.

TLC publishes each month about 2-3 months late; a month that is not out yet answers
HTTP 403. Without --end, the newest published month is found by probing backwards
from the current month.
"""

from __future__ import annotations

import argparse
import logging
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import date
from pathlib import Path

BASE_URL = "https://d37ci6vzurychx.cloudfront.net"
ZONES_FILE = "taxi_zone_lookup.csv"
DEFAULT_OUT = Path(__file__).resolve().parent.parent / "data" / "raw"
# Generic client name: no personal details in requests to outside services
USER_AGENT = "nyc-taxi-data-platform/1.0"
TIMEOUT_S = 60
ATTEMPTS = 4
# How far back to look for the newest published month (normal delay is 2-3 months)
MAX_PUBLISH_DELAY_MONTHS = 6
CHUNK = 1 << 20
PARQUET_MAGIC = b"PAR1"

log = logging.getLogger("download_tlc")


class NotPublished(Exception):
    """The file does not exist (yet) on the TLC CDN."""


@dataclass(frozen=True)
class Month:
    year: int
    month: int

    @classmethod
    def parse(cls, value: str) -> Month:
        try:
            year, month = (int(x) for x in value.split("-"))
        except ValueError:
            raise argparse.ArgumentTypeError(f"expected YYYY-MM, got {value!r}") from None
        if not 1 <= month <= 12:
            raise argparse.ArgumentTypeError(f"month out of range in {value!r}")
        return cls(year, month)

    def __str__(self) -> str:
        return f"{self.year:04d}-{self.month:02d}"

    def next(self) -> Month:
        return Month(self.year + 1, 1) if self.month == 12 else Month(self.year, self.month + 1)

    def prev(self) -> Month:
        return Month(self.year - 1, 12) if self.month == 1 else Month(self.year, self.month - 1)

    def __le__(self, other: Month) -> bool:
        return (self.year, self.month) <= (other.year, other.month)


def trips_url(month: Month) -> str:
    return f"{BASE_URL}/trip-data/yellow_tripdata_{month}.parquet"


def _request(url: str, method: str = "GET") -> urllib.request.Request:
    return urllib.request.Request(url, method=method, headers={"User-Agent": USER_AGENT})


def _with_retries(action, url: str):
    """Run action() and retry transient failures (network errors, HTTP 5xx/429).

    403/404 mean "not published" on this CDN and are raised as NotPublished at once.
    """
    for attempt in range(1, ATTEMPTS + 1):
        try:
            return action()
        except urllib.error.HTTPError as exc:
            if exc.code in (403, 404):
                raise NotPublished(url) from None
            if exc.code != 429 and exc.code < 500:
                raise
            error: Exception = exc
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            error = exc
        if attempt == ATTEMPTS:
            raise error
        wait = 2**attempt
        log.warning("%s: %s, retry %d/%d in %ds", url, error, attempt, ATTEMPTS - 1, wait)
        time.sleep(wait)
    raise AssertionError("unreachable")


def remote_size(url: str) -> int:
    """Content-Length of a published file; raises NotPublished when it is not out."""

    def head() -> int:
        with urllib.request.urlopen(_request(url, "HEAD"), timeout=TIMEOUT_S) as resp:
            return int(resp.headers["Content-Length"])

    return _with_retries(head, url)


def latest_published(today: date) -> Month:
    month = Month(today.year, today.month)
    for _ in range(MAX_PUBLISH_DELAY_MONTHS + 1):
        try:
            remote_size(trips_url(month))
            return month
        except NotPublished:
            month = month.prev()
    raise SystemExit(f"No published month found in the last {MAX_PUBLISH_DELAY_MONTHS} months")


def _is_parquet(path: Path) -> bool:
    """A complete Parquet file starts and ends with the PAR1 magic bytes."""
    with path.open("rb") as f:
        head = f.read(4)
        f.seek(-4, 2)
        return head == PARQUET_MAGIC and f.read(4) == PARQUET_MAGIC


def download(url: str, dest: Path, check_parquet: bool) -> str:
    """Fetch url into dest; returns "skipped" or "downloaded".

    An existing file is kept only when its size matches the remote one, so a file
    that TLC re-published (they do correct past months) is fetched again.
    """
    size = remote_size(url)
    if dest.exists() and dest.stat().st_size == size:
        return "skipped"

    tmp = dest.with_name(dest.name + ".part")

    def fetch() -> None:
        with (
            urllib.request.urlopen(_request(url), timeout=TIMEOUT_S) as resp,
            tmp.open("wb") as out,
        ):
            while chunk := resp.read(CHUNK):
                out.write(chunk)

    try:
        _with_retries(fetch, url)
        got = tmp.stat().st_size
        if got != size:
            raise OSError(f"{dest.name}: got {got} bytes, expected {size}")
        if check_parquet and not _is_parquet(tmp):
            raise OSError(f"{dest.name}: not a valid Parquet file")
        # Rename only after a complete, checked download: readers never see partial files
        tmp.replace(dest)
    finally:
        tmp.unlink(missing_ok=True)
    return "downloaded"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "--start",
        type=Month.parse,
        default=Month(2025, 1),
        help="first month, YYYY-MM (default 2025-01)",
    )
    parser.add_argument(
        "--end", type=Month.parse, help="last month, YYYY-MM (default: latest published)"
    )
    parser.add_argument(
        "--out", type=Path, default=DEFAULT_OUT, help=f"target folder (default {DEFAULT_OUT})"
    )
    parser.add_argument("--workers", type=int, default=4, help="parallel downloads (default 4)")
    parser.add_argument("--dry-run", action="store_true", help="list the files, download nothing")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    end = args.end or latest_published(date.today())
    if not args.start <= end:
        parser.error(f"--start {args.start} is after --end {end}")
    months = [args.start]
    while months[-1] != end:
        months.append(months[-1].next())
    log.info("Yellow taxi %s .. %s (%d months) -> %s", args.start, end, len(months), args.out)

    # (url, destination, is_parquet)
    jobs = [(f"{BASE_URL}/misc/{ZONES_FILE}", args.out / ZONES_FILE, False)]
    jobs += [(trips_url(m), args.out / f"yellow_tripdata_{m}.parquet", True) for m in months]

    if args.dry_run:
        for url, dest, _ in jobs:
            state = "exists" if dest.exists() else "missing"
            print(f"{state:8} {dest.name:40} {url}")
        return 0

    args.out.mkdir(parents=True, exist_ok=True)
    results: dict[str, list[str]] = {
        "downloaded": [],
        "skipped": [],
        "not published": [],
        "failed": [],
    }
    started = time.monotonic()
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        futures = {pool.submit(download, url, dest, is_pq): dest for url, dest, is_pq in jobs}
        for future in as_completed(futures):
            name = futures[future].name
            try:
                outcome = future.result()
            except NotPublished:
                outcome = "not published"
                log.warning("%s is not published (yet)", name)
            except Exception as exc:  # report every failed file, keep the others going
                outcome = "failed"
                log.error("%s failed: %s", name, exc)
            else:
                log.info("%-11s %s", outcome, name)
            results[outcome].append(name)

    total_mb = sum((args.out / n).stat().st_size for n in results["downloaded"]) / 1e6
    log.info(
        "Done in %.0fs: %d downloaded (%.0f MB), %d already up to date, "
        "%d not published, %d failed",
        time.monotonic() - started,
        len(results["downloaded"]),
        total_mb,
        len(results["skipped"]),
        len(results["not published"]),
        len(results["failed"]),
    )
    return 1 if results["failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
