from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq

from simulator.reader import (
    PICKUP_IDX,
    TRIP_COLUMNS,
    _row_groups_after,
    iter_rows,
    month_bounds,
    normalize,
    sorted_path,
    write_sorted,
)


def _source_table() -> pa.Table:
    # Mimics TLC column names/types, unsorted, with out-of-month outliers
    return pa.table(
        {
            "VendorID": pa.array([2, 1, 2, 1], pa.int32()),
            "tpep_pickup_datetime": pa.array(
                [
                    datetime(2024, 1, 15, 10, 0),
                    datetime(2002, 12, 31, 23, 0),  # outlier
                    datetime(2024, 1, 1, 0, 5),
                    datetime(2024, 2, 1, 0, 0),  # next month
                ],
                pa.timestamp("us"),
            ),
            "passenger_count": pa.array([1.0, None, 2.0, 1.0], pa.float64()),
            "PULocationID": pa.array([132, 1, 236, 48], pa.int32()),
            "Airport_fee": pa.array([1.75, 0.0, None, 0.0], pa.float64()),
            "total_amount": pa.array([70.5, 10.0, 15.2, 9.0], pa.float64()),
        }
    )


def test_month_bounds_handles_december():
    assert month_bounds("2024-12") == (datetime(2024, 12, 1), datetime(2025, 1, 1))


def test_normalize_maps_columns_filters_month_and_sorts():
    out = normalize(_source_table(), "2024-01")

    assert out.column_names == TRIP_COLUMNS
    assert out["pickup_datetime"].to_pylist() == [
        datetime(2024, 1, 1, 0, 5),
        datetime(2024, 1, 15, 10, 0),
    ]
    assert out["passenger_count"].to_pylist() == [2, 1]
    assert out["pu_location_id"].to_pylist() == [236, 132]
    assert out["airport_fee"].to_pylist() == [None, 1.75]
    # Columns missing from the source are null-filled
    assert out["dropoff_datetime"].null_count == 2


def test_normalize_resumes_strictly_after_given_pickup():
    out = normalize(_source_table(), "2024-01", after=datetime(2024, 1, 1, 0, 5))
    rows = list(zip(*[c.to_pylist() for c in out.columns], strict=True))
    assert [r[PICKUP_IDX] for r in rows] == [datetime(2024, 1, 15, 10, 0)]


def _rows(table: pa.Table) -> list[tuple]:
    return list(zip(*[c.to_pylist() for c in table.columns], strict=True))


def _write_raw(tmp_path, table: pa.Table):
    raw = tmp_path / "yellow_tripdata_2024-01.parquet"
    pq.write_table(table, raw)
    return raw


def _month_table(days: list[int]) -> pa.Table:
    # One in-month trip per day, written in the given (unsorted) order
    return pa.table(
        {
            "tpep_pickup_datetime": pa.array(
                [datetime(2024, 1, d, 12, 0) for d in days], pa.timestamp("us")
            ),
            "PULocationID": pa.array(days, pa.int32()),
        }
    )


def test_iter_rows_creates_sorted_copy_and_matches_normalize(tmp_path):
    raw = _write_raw(tmp_path, _source_table())

    rows = list(iter_rows(raw, "2024-01"))

    assert sorted_path(raw).exists()
    # Streaming the stored copy yields exactly what the in-memory normalize produces
    assert rows == _rows(normalize(_source_table(), "2024-01"))


def test_iter_rows_resume_skips_replayed_row_groups(tmp_path):
    raw = _write_raw(tmp_path, _month_table([5, 1, 6, 3, 2, 4]))
    write_sorted(raw, sorted_path(raw), "2024-01", row_group_size=2)
    after = datetime(2024, 1, 3, 12, 0)

    pf = pq.ParquetFile(sorted_path(raw))
    # Groups: [1,2] [3,4] [5,6] -> the first one is fully replayed, the second only partly
    assert _row_groups_after(pf, after) == [1, 2]

    rows = list(iter_rows(raw, "2024-01", after=after, chunk_size=1))
    assert [r[PICKUP_IDX].day for r in rows] == [4, 5, 6]


def test_iter_rows_skips_month_already_replayed(tmp_path):
    raw = _write_raw(tmp_path, _month_table([1, 2]))
    assert list(iter_rows(raw, "2024-01", after=datetime(2024, 2, 1))) == []
    # Nothing to replay: the month is not even sorted
    assert not sorted_path(raw).exists()
