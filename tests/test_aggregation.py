from datetime import datetime

from nyc_taxi.aggregation import (
    count_zone_hours,
    month_hour_grid,
    fill_zero_hours,
    attach_window_features,
    combine_source_month_counts,
)


def test_demand_eligibility_filter(phase3_spark):
    trips = phase3_spark.createDataFrame(
        [
            (1, datetime(2025, 1, 10, 8), True),
            (1, datetime(2025, 1, 10, 8), True),
            (1, datetime(2025, 1, 10, 8), False),
        ],
        "PULocationID long, "
        "pickup_hour timestamp_ntz, "
        "is_demand_eligible boolean",
    )

    result = count_zone_hours(trips)
    assert result.first().pickup_count == 2


def test_leap_year_hour_grid(phase3_spark):
    zones = phase3_spark.createDataFrame(
        [(1,), (2,)],
        "LocationID long",
    )

    grid = month_hour_grid(
        phase3_spark, zones, 2024, 2
    )

    assert grid.count() == 2 * 29 * 24


def test_zero_count_representation(phase3_spark):
    zones = phase3_spark.createDataFrame(
        [(1,)],
        "LocationID long",
    )

    observed = phase3_spark.createDataFrame(
        [(1, datetime(2023, 1, 1, 8), 5)],
        "PULocationID long, "
        "pickup_hour timestamp_ntz, "
        "pickup_count long",
    )

    grid = month_hour_grid(
        phase3_spark, zones, 2023, 1
    )

    filled = fill_zero_hours(grid, observed)

    assert filled.count() == 31 * 24

    nine_am = filled.filter(
        "pickup_hour = TIMESTAMP_NTZ'2023-01-01 09:00:00'"
    ).first()

    assert nine_am.pickup_count == 0


def test_historical_window_features(phase3_spark):
    demand = phase3_spark.createDataFrame(
        [
            (1, datetime(2023, 1, 1, 0), 3),
            (1, datetime(2023, 1, 1, 1), 0),
            (1, datetime(2023, 1, 1, 2), 6),
        ],
        "PULocationID long, "
        "pickup_hour timestamp_ntz, "
        "pickup_count long",
    )

    result = (
        attach_window_features(demand)
        .orderBy("pickup_hour")
        .collect()
    )

    assert [
        r.previous_hour_demand for r in result
    ] == [None, 3, 0]

    assert [
        r.trailing_24h_mean for r in result
    ] == [3.0, 1.5, 3.0]

    assert [
        r.previous_24h_mean for r in result
    ] == [None, 3.0, 1.5]


def test_window_crosses_month_boundary(phase3_spark):
    demand = phase3_spark.createDataFrame(
        [
            (1, datetime(2023, 1, 31, 23), 7),
            (1, datetime(2023, 2, 1, 0), 2),
        ],
        "PULocationID long, "
        "pickup_hour timestamp_ntz, "
        "pickup_count long",
    )

    result = (
        attach_window_features(demand)
        .orderBy("pickup_hour")
        .collect()
    )

    assert result[1].previous_hour_demand == 7
    assert result[1].previous_24h_mean == 7.0

def test_source_month_boundary_combination(phase3_spark):
    """
    Verify that partial counts from different source
    files are grouped by actual pickup calendar hour.
    """

    partials = phase3_spark.createDataFrame(
        [
            # January source: January pickup
            (1, datetime(2023, 1, 31, 23), 4),

            # January source: February pickup
            (1, datetime(2023, 2, 1, 0), 2),

            # February source: same February hour
            (1, datetime(2023, 2, 1, 0), 3),
        ],
        "PULocationID long, "
        "pickup_hour timestamp_ntz, "
        "pickup_count long",
    )

    result = combine_source_month_counts(partials)

    rows = result.orderBy("pickup_hour").collect()

    assert len(rows) == 2

    assert rows[0].pickup_count == 4
    assert rows[0].pickup_year == 2023
    assert rows[0].pickup_month == 1

    assert rows[1].pickup_count == 5
    assert rows[1].pickup_year == 2023
    assert rows[1].pickup_month == 2

    assert sum(row.pickup_count for row in rows) == 9
