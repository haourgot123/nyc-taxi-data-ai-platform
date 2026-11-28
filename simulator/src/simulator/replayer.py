"""Replay trips into PostgreSQL following their pickup time, at a speed multiplier.

How it works:
  * A simulated clock starts at the first pickup time and advances `speed` times faster
    than real time.
  * Every `tick` seconds, all trips whose pickup <= simulated "now" are inserted.
  * Append-only: completed trips are never updated or deleted, so Debezium emits
    only create events (op=c).
"""

from __future__ import annotations

import logging
import signal
import time
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

import psycopg

from simulator import db
from simulator.download import trips_file
from simulator.reader import PICKUP_IDX, iter_rows, sorted_path

log = logging.getLogger(__name__)


def sim_time(sim_start: datetime, wall_start: float, wall_now: float, speed: float) -> datetime:
    """Simulated clock: real elapsed seconds scaled by `speed`, offset from `sim_start`."""
    return sim_start + timedelta(seconds=(wall_now - wall_start) * speed)


@dataclass
class ReplayOptions:
    months: list[str]
    raw_dir: Path
    speed: float
    tick: float = 1.0
    max_rows: int | None = None


class Replayer:
    def __init__(self, conn: psycopg.Connection, opts: ReplayOptions) -> None:
        self.conn = conn
        self.opts = opts
        self.inserted = 0
        self._stop = False

    # Ctrl+C / `docker stop` only sets a flag: the current tick still commits,
    # so a stop never leaves a half-applied batch behind
    def _handle_stop(self, signum, _frame) -> None:
        log.info("Received signal %s, stopping after the current tick", signum)
        self._stop = True

    def _rows(self, after: datetime | None) -> Iterator[tuple]:
        """Chain all months into one pickup-ordered stream (months must be in order)."""
        for month in self.opts.months:
            path = self.opts.raw_dir / trips_file(month)
            # The raw file is only needed to build the sorted copy when it is missing
            if not path.exists() and not sorted_path(path).exists():
                raise FileNotFoundError(f"{path} not found, run `simulator download` first")
            log.info("Replaying %s", path.name)
            yield from iter_rows(path, month, after=after)

    def run(self) -> int:
        signal.signal(signal.SIGINT, self._handle_stop)
        signal.signal(signal.SIGTERM, self._handle_stop)

        # Resume: skip every trip already in the table, so restarts do not duplicate data
        after = db.latest_pickup(self.conn)
        if after:
            log.info("Resuming after pickup %s", after)
        rows = self._rows(after)
        # One-row lookahead: `pending` is the next trip not yet inserted
        pending = next(rows, None)
        if pending is None:
            log.info("Nothing to replay")
            return 0

        # Anchor the simulated clock to the first trip to replay;
        # monotonic() is immune to system clock changes
        sim_start = pending[PICKUP_IDX]
        wall_start = time.monotonic()
        log.info("Replay started at simulated time %s (speed x%s)", sim_start, self.opts.speed)

        while pending is not None and not self._stop:
            now = sim_time(sim_start, wall_start, time.monotonic(), self.opts.speed)
            # Collect every trip whose pickup time has "happened" on the simulated clock
            due: list[tuple] = []
            while pending is not None and pending[PICKUP_IDX] <= now:
                # --max-rows reached: end the stream after this tick
                if self.opts.max_rows and self.inserted + len(due) >= self.opts.max_rows:
                    pending = None
                    break
                due.append(pending)
                pending = next(rows, None)

            if due:
                db.insert_trips(self.conn, due)
                # One commit per tick: the trips of a tick land in the WAL together
                self.conn.commit()
                self.inserted += len(due)
                log.info(
                    "sim=%s +%d trips (total %d)",
                    now.strftime("%Y-%m-%d %H:%M:%S"),
                    len(due),
                    self.inserted,
                )
            if pending is not None and not self._stop:
                time.sleep(self.opts.tick)

        log.info("Replay finished: inserted=%d", self.inserted)
        return self.inserted
