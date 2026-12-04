"""Where the pickups per zone and hour come from.

- Raw TLC Parquet files (DuckDB): offline work in the notebook.
- The lakehouse (Trino): the retrain job and scheduled forecasts. Gold
  mart_demand_zone_hourly counts pickups from silver.trips with the same rules as the
  Parquet query below, so both sources give the same table.

Both return pickups as (zone, hour, pickups) without the zero hours, and zones as
(zone, borough, zone_name, service_zone, is_airport) for zones 1-263.
"""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

import polars as pl

from demand_forecast.features import AIRPORT_ZONES, FORECAST_ZONES

# Same rules as Silver (spark-jobs/.../bronze_to_silver/transforms.py), so the target
# matches what the pipeline will count from silver.trips. A NULL value passes a rule,
# as in add_reject_reasons; refunds/voids (negative amounts) are adjustments, not trips.
_HOURLY_PICKUPS_SQL = """
WITH trips AS (
    SELECT
        PULocationID AS zone,
        DOLocationID AS do_zone,
        tpep_pickup_datetime AS pickup,
        tpep_dropoff_datetime AS dropoff,
        epoch(tpep_dropoff_datetime) - epoch(tpep_pickup_datetime) AS duration_s,
        trip_distance,
        passenger_count,
        fare_amount,
        total_amount
    FROM read_parquet($files, union_by_name = true)
    -- TLC month files hold a few stray rows from other months/years
    WHERE tpep_pickup_datetime >= $start AND tpep_pickup_datetime < $end
)
SELECT zone, date_trunc('hour', pickup) AS hour, count(*)::INTEGER AS pickups
FROM trips
WHERE zone BETWEEN 1 AND 263
  AND NOT coalesce(fare_amount < 0 OR total_amount < 0, false)
  AND coalesce(dropoff > pickup, true)
  AND coalesce(duration_s <= 24 * 3600, true)
  AND coalesce(trip_distance >= 0, true)
  AND coalesce(CASE WHEN duration_s > 0 THEN trip_distance / (duration_s / 3600.0) END <= 80, true)
  AND coalesce(passenger_count BETWEEN 0 AND 9, true)
  AND coalesce(do_zone BETWEEN 1 AND 265, true)
GROUP BY ALL
"""


def load_hourly_pickups(files: list[Path], start: datetime, end: datetime) -> pl.DataFrame:
    """Valid pickups per (zone, hour) for pickups in [start, end).

    Hours without trips are absent: build_grid adds them as zeros.
    """
    # Notebook-only dependency (the "notebook" extra): the pipeline reads the lakehouse
    import duckdb

    con = duckdb.connect()
    params = {"files": [str(f) for f in files], "start": start, "end": end}
    return con.sql(_HOURLY_PICKUPS_SQL, params=params).pl()


def load_zones(lookup_csv: Path) -> pl.DataFrame:
    zones = pl.read_csv(lookup_csv).rename(
        {
            "LocationID": "zone",
            "Borough": "borough",
            "Zone": "zone_name",
            "service_zone": "service_zone",
        }
    )
    return zones.filter(pl.col("zone").is_in(list(FORECAST_ZONES))).with_columns(
        pl.col("zone").is_in(list(AIRPORT_ZONES)).alias("is_airport")
    )


# ---------- Lakehouse (Trino) ----------

_MART_PICKUPS_SQL = """
SELECT location_id AS zone,
       date_add('hour', trip_hour, CAST(trip_date AS timestamp)) AS hour,
       pickups
FROM gold.mart_demand_zone_hourly
WHERE trip_date >= DATE '{start}' AND pickups > 0 AND location_id BETWEEN 1 AND 263
"""

_DIM_ZONE_SQL = """
SELECT location_id AS zone, borough, zone AS zone_name, service_zone, is_airport
FROM gold.dim_zone
WHERE location_id BETWEEN 1 AND 263
"""


def trino_connect(host: str, port: int, user: str):
    """Read-only connection to the lakehouse catalog (Trino denies writes on it)."""
    import trino

    return trino.dbapi.connect(host=host, port=port, user=user, catalog="lakehouse")


def _query(conn, sql: str, schema: dict) -> pl.DataFrame:
    cur = conn.cursor()
    cur.execute(sql)
    rows = cur.fetchall()
    return pl.DataFrame(rows, schema=schema, orient="row")


def mart_data_end(conn) -> datetime | None:
    """End (exclusive) of the complete hours in Gold, or None when the mart is empty.

    The newest hour with pickups may still be filling up (Bronze commits every few
    minutes), so it is the end, not part of the data.
    """
    cur = conn.cursor()
    cur.execute(
        "SELECT max(date_add('hour', trip_hour, CAST(trip_date AS timestamp))) "
        "FROM gold.mart_demand_zone_hourly WHERE pickups > 0"
    )
    return cur.fetchone()[0]


def load_mart_pickups(conn, start: datetime) -> pl.DataFrame:
    """Pickups per (zone, hour) from Gold, for days from `start` on."""
    return _query(
        conn,
        _MART_PICKUPS_SQL.format(start=start.date().isoformat()),
        {"zone": pl.Int64, "hour": pl.Datetime("us"), "pickups": pl.Int32},
    ).filter(pl.col("hour") >= start)


def load_dim_zones(conn) -> pl.DataFrame:
    return _query(
        conn,
        _DIM_ZONE_SQL,
        {
            "zone": pl.Int64,
            "borough": pl.Utf8,
            "zone_name": pl.Utf8,
            "service_zone": pl.Utf8,
            "is_airport": pl.Boolean,
        },
    )
