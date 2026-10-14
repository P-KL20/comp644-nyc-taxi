from datetime import datetime

from nyc_taxi.features import add_trip_features


def test_calendar_duration_speed(phase3_spark):
    trips = phase3_spark.createDataFrame(
        [
            (datetime(2025, 1, 10, 8, 14), 300, 2.5, True),
            (datetime(2025, 1, 11, 9, 10), 0, 0.0, False),
        ],
        "tpep_pickup_datetime timestamp_ntz, "
        "qc_trip_duration_seconds long, "
        "trip_distance double, "
        "is_travel_eligible boolean",
    )

    result = (
        add_trip_features(trips)
        .orderBy("tpep_pickup_datetime")
        .collect()
    )

    friday = result[0]
    saturday = result[1]

    assert friday.hour_of_day == 8
    assert friday.day_of_week == 4
    assert friday.is_weekend is False
    assert friday.trip_duration_minutes == 5.0
    assert friday.average_trip_speed_mph == 30.0

    assert saturday.day_of_week == 5
    assert saturday.is_weekend is True
    assert saturday.trip_duration_minutes is None
    assert saturday.average_trip_speed_mph is None