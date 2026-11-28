"""Read TLC Yellow Taxi parquet files into rows matching the `trips` table."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

log = logging.getLogger(__name__)

# ~64k trips per row group: small enough that a resume skips most of a month cheaply
SORTED_ROW_GROUP_SIZE = 65_536

# Target column -> Arrow type, in INSERT order (trip_id and audit columns are DB-generated)
TRIP_SCHEMA: dict[str, pa.DataType] = {
    "vendor_id": pa.int16(),
    "pickup_datetime": pa.timestamp("us"),
    "dropoff_datetime": pa.timestamp("us"),
    "passenger_count": pa.int16(),
    "trip_distance": pa.float64(),
    "ratecode_id": pa.int16(),
    "store_and_fwd_flag": pa.string(),
    "pu_location_id": pa.int32(),
    "do_location_id": pa.int32(),
    "payment_type": pa.int16(),
    "fare_amount": pa.float64(),
    "extra": pa.float64(),
    "mta_tax": pa.float64(),
    "tip_amount": pa.float64(),
    "tolls_amount": pa.float64(),
    "improvement_surcharge": pa.float64(),
    "total_amount": pa.float64(),
    "congestion_surcharge": pa.float64(),
    "airport_fee": pa.float64(),
}
TRIP_COLUMNS = list(TRIP_SCHEMA)
PICKUP_IDX = TRIP_COLUMNS.index("pickup_datetime")

# Source column names (lower-cased; TLC casing varies, e.g. Airport_fee vs airport_fee)
_SOURCE_TO_TARGET = {
    "vendorid": "vendor_id",
    "tpep_pickup_datetime": "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime",
    "passenger_count": "passenger_count",
    "trip_distance": "trip_distance",
    "ratecodeid": "ratecode_id",
    "store_and_fwd_flag": "store_and_fwd_flag",
    "pulocationid": "pu_location_id",
    "dolocationid": "do_location_id",
    "payment_type": "payment_type",
    "fare_amount": "fare_amount",
    "extra": "extra",
    "mta_tax": "mta_tax",
    "tip_amount": "tip_amount",
    "tolls_amount": "tolls_amount",
    "improvement_surcharge": "improvement_surcharge",
    "total_amount": "total_amount",
    "congestion_surcharge": "congestion_surcharge",
    "airport_fee": "airport_fee",
}


def month_bounds(month: str) -> tuple[datetime, datetime]:
    """'2024-01' -> (2024-01-01, 2024-02-01)."""
    start = datetime.strptime(month, "%Y-%m")
    end = (
        start.replace(year=start.year + 1, month=1)
        if start.month == 12
        else start.replace(month=start.month + 1)
    )
    return start, end


def normalize(table: pa.Table, month: str, after: datetime | None = None) -> pa.Table:
    """Rename/cast to the trips schema, keep pickups inside `month` (and > `after`), sort.

    TLC files contain outliers (e.g. pickups in 2002 or the next month); they are dropped
    so the replay clock moves monotonically through the month.
    """
    # 1. Map TLC column names (case-insensitive) to our snake_case schema
    renamed = {}
    for name in table.column_names:
        target = _SOURCE_TO_TARGET.get(name.lower())
        if target:
            renamed[target] = table[name]

    # 2. Build columns in INSERT order with target types; columns missing in older
    #    TLC files (e.g. airport_fee before 2022) become all-null
    columns = []
    for col, dtype in TRIP_SCHEMA.items():
        if col in renamed:
            # safe=False: TLC stores counts as doubles (1.0); nulls stay null
            columns.append(pc.cast(renamed[col], dtype, safe=False))
        else:
            columns.append(pa.nulls(table.num_rows, dtype))
    out = pa.Table.from_arrays(columns, names=TRIP_COLUMNS)

    # 3. Keep only pickups inside the file's month (and after the resume point), then sort
    start, end = month_bounds(month)
    ts = pa.timestamp("us")
    pickup = out["pickup_datetime"]
    # Null pickups evaluate to null and are dropped by filter()
    mask = pc.and_(
        pc.greater_equal(pickup, pa.scalar(start, ts)),
        pc.less(pickup, pa.scalar(end, ts)),
    )
    if after:
        mask = pc.and_(mask, pc.greater(pickup, pa.scalar(after, ts)))
    return out.filter(mask).sort_by("pickup_datetime")


def sorted_path(raw: Path) -> Path:
    """yellow_tripdata_2024-01.parquet -> yellow_tripdata_2024-01.sorted.parquet."""
    return raw.with_name(f"{raw.stem}.sorted.parquet")


def write_sorted(
    raw: Path, dest: Path, month: str, row_group_size: int = SORTED_ROW_GROUP_SIZE
) -> None:
    """Normalize + sort one TLC month once and store it in the trips schema.

    TLC files are not ordered by pickup time, so sorting needs the whole month in memory
    (~3M rows, over 1GB at peak). Doing it once here lets every replay stream the result.
    """
    # Read only the columns we use (parquet is columnar, so this saves IO and memory)
    available = {n.lower(): n for n in pq.read_schema(raw).names}
    wanted = [available[s] for s in _SOURCE_TO_TARGET if s in available]
    table = normalize(pq.read_table(raw, columns=wanted), month)
    # Write then rename: a crash mid-write never leaves a truncated file behind.
    # Row group min/max statistics on pickup_datetime let a resume skip whole groups
    tmp = dest.with_name(dest.name + ".part")
    pq.write_table(table, tmp, row_group_size=row_group_size, compression="zstd")
    tmp.rename(dest)


def ensure_sorted(raw: Path, month: str) -> Path:
    """Path of the sorted copy of `raw`, created on first use (older downloads)."""
    dest = sorted_path(raw)
    if not dest.exists():
        log.info("Sorting %s by pickup time (one-off)", raw.name)
        write_sorted(raw, dest, month)
    return dest


def _row_groups_after(pf: pq.ParquetFile, after: datetime | None) -> list[int]:
    """Row groups that may hold pickups > `after` (all of them when `after` is None)."""
    groups = []
    for i in range(pf.num_row_groups):
        stats = pf.metadata.row_group(i).column(PICKUP_IDX).statistics
        # Sorted file: a group whose latest pickup is <= after was fully replayed already
        if after and stats is not None and stats.has_min_max and stats.max <= after:
            continue
        groups.append(i)
    return groups


def iter_rows(
    raw: Path, month: str, after: datetime | None = None, chunk_size: int = 10_000
) -> Iterator[tuple]:
    """Yield trips rows (tuples in TRIP_COLUMNS order) sorted by pickup time.

    Streams the pre-sorted copy of the month chunk by chunk, so memory stays at a few
    chunks instead of the whole month.
    """
    _, end = month_bounds(month)
    # Month fully replayed already: skip without reading the file
    if after and after >= end:
        return
    pf = pq.ParquetFile(ensure_sorted(raw, month))
    cutoff = pa.scalar(after, pa.timestamp("us")) if after else None
    for batch in pf.iter_batches(batch_size=chunk_size, row_groups=_row_groups_after(pf, after)):
        # The first kept row group can still start with already-replayed trips
        if cutoff is not None:
            batch = batch.filter(pc.greater(batch.column(PICKUP_IDX), cutoff))
        cols = [batch.column(i).to_pylist() for i in range(batch.num_columns)]
        yield from zip(*cols, strict=True)
