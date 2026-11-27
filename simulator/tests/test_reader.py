from datetime import datetime

import pyarrow as pa

from simulator.reader import PICKUP_IDX, TRIP_COLUMNS, month_bounds, normalize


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
