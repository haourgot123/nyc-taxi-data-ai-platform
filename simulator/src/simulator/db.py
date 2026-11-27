"""PostgreSQL access for the simulator."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import datetime
from importlib import resources
from pathlib import Path

import psycopg

from simulator.reader import TRIP_COLUMNS

log = logging.getLogger(__name__)

# Column list comes from reader.TRIP_COLUMNS, so row tuples and SQL always match;
# trip_id and created_at are filled by DB defaults
_COPY_TRIPS = f"COPY public.trips ({', '.join(TRIP_COLUMNS)}) FROM STDIN"


def connect(conninfo: str) -> psycopg.Connection:
    return psycopg.connect(conninfo)


def init_schema(conn: psycopg.Connection) -> None:
    # schema.sql ships inside the package, so this works from any working directory
    sql = resources.files("simulator").joinpath("schema.sql").read_text()
    # No parameters -> psycopg uses the simple protocol, which allows multiple statements
    conn.execute(sql)
    conn.commit()
    log.info("Schema ready (public.taxi_zones, public.trips)")


def load_zones(conn: psycopg.Connection, csv_path: Path) -> int:
    """Load taxi_zone_lookup.csv; existing zones are kept (idempotent)."""
    # COPY into a temp stage table, then upsert: COPY itself has no ON CONFLICT
    with conn.cursor() as cur:
        cur.execute(
            "CREATE TEMP TABLE zones_stage "
            "(location_id integer, borough text, zone text, service_zone text) ON COMMIT DROP"
        )
        with cur.copy("COPY zones_stage FROM STDIN WITH (FORMAT csv, HEADER true)") as copy:
            copy.write(csv_path.read_bytes())
        cur.execute(
            "INSERT INTO public.taxi_zones SELECT * FROM zones_stage "
            "ON CONFLICT (location_id) DO NOTHING"
        )
        inserted = cur.rowcount
    conn.commit()
    log.info("Loaded %d new taxi zones", inserted)
    return inserted


def latest_pickup(conn: psycopg.Connection) -> datetime | None:
    row = conn.execute("SELECT max(pickup_datetime) FROM public.trips").fetchone()
    return row[0] if row else None


def insert_trips(conn: psycopg.Connection, rows: Sequence[tuple]) -> None:
    """Append trips (caller commits).

    COPY streams all rows in one round trip, much faster than per-row INSERTs; Postgres
    still logs one insert per row in the WAL, so Debezium emits one op=c event per trip.
    """
    if not rows:
        return
    with conn.cursor() as cur, cur.copy(_COPY_TRIPS) as copy:
        for row in rows:
            copy.write_row(row)
