"""Gold dimensions: zones (with map coordinates) and a calendar with US holidays."""

import csv
import io
import pkgutil
from datetime import date, timedelta
from typing import List, Tuple

import holidays
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse_jobs import ddl
from lakehouse_jobs.silver_to_gold.reference import AIRPORTS


def _read_seed(name: str) -> List[dict]:
    """Seeds shipped with the package, built by scripts/build_zone_centroids.py."""
    raw = pkgutil.get_data("lakehouse_jobs", f"seeds/{name}").decode()
    return list(csv.DictReader(io.StringIO(raw)))


def load_zone_centroids(spark: SparkSession) -> DataFrame:
    """Zone centroids (WGS84) for bubble and arc maps."""
    rows = [
        (int(r["location_id"]), float(r["lat"]), float(r["lon"]))
        for r in _read_seed("taxi_zone_centroids.csv")
    ]
    return spark.createDataFrame(rows, "location_id INT, lat DOUBLE, lon DOUBLE")


def load_zone_boundaries(spark: SparkSession) -> DataFrame:
    """Simplified zone outlines (JSON [lon, lat] arrays) for polygon maps."""
    rows = [(int(r["location_id"]), r["boundary"]) for r in _read_seed("taxi_zone_boundaries.csv")]
    return spark.createDataFrame(rows, "location_id INT, boundary STRING")


def build_dim_zone(zones: DataFrame, centroids: DataFrame, boundaries: DataFrame) -> DataFrame:
    airport_map = F.create_map(*[F.lit(x) for kv in AIRPORTS.items() for x in kv])
    return (
        zones.join(centroids, "location_id", "left")
        .join(boundaries, "location_id", "left")
        .withColumn("airport_code", airport_map[F.col("location_id")])
        .withColumn("is_airport", F.col("airport_code").isNotNull())
        .select(*ddl.GOLD_DIM_ZONE_SCHEMA.fieldNames())
    )


def date_rows(start: date, end: date) -> List[Tuple]:
    """Calendar rows for every day in [start, end] (inclusive)."""
    us_holidays = holidays.US(years=range(start.year, end.year + 1))
    rows = []
    day = start
    while day <= end:
        holiday = us_holidays.get(day)
        rows.append(
            (
                day,
                day.year,
                (day.month - 1) // 3 + 1,
                day.month,
                day.strftime("%B"),
                day.isocalendar()[1],
                day.day,
                day.isoweekday(),  # 1 = Monday ... 7 = Sunday
                day.strftime("%A"),
                day.isoweekday() >= 6,
                holiday is not None,
                holiday,
            )
        )
        day += timedelta(days=1)
    return rows


def build_dim_date(spark: SparkSession, start: date, end: date) -> DataFrame:
    return spark.createDataFrame(date_rows(start, end), ddl.GOLD_DIM_DATE_SCHEMA)
