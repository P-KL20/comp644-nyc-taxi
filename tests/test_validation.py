import os
import sys
from datetime import datetime
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = ROOT / "src"

if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))


from nyc_taxi.validation import (  # noqa: E402
    add_quality_flags,
    canonicalize_trip_schema,
    drop_exact_duplicates,
)


@pytest.fixture(scope="session")
def spark():
    os.environ["PYSPARK_PYTHON"] = (
        sys.executable
    )
    os.environ["PYSPARK_DRIVER_PYTHON"] = (
        sys.executable
    )

    session = (
        SparkSession.builder
        .appName(
            "COMP644-Phase2-Tests"
        )
        .master("local[2]")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel(
        "WARN"
    )

    yield session

    session.stop()


def make_raw_row():
    return {
        "VendorID": 1,
        "tpep_pickup_datetime":
            datetime(
                2025,
                1,
                10,
                10,
                0,
                0,
            ),
        "tpep_dropoff_datetime":
            datetime(
                2025,
                1,
                10,
                10,
                15,
                0,
            ),
        "passenger_count": 1.0,
        "trip_distance": 2.5,
        "RatecodeID": 1.0,
        "store_and_fwd_flag": "N",
        "PULocationID": 1,
        "DOLocationID": 2,
        "payment_type": 1,
        "fare_amount": 15.0,
        "extra": 1.0,
        "mta_tax": 0.5,
        "tip_amount": 3.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 1.0,
        "total_amount": 20.5,
        "congestion_surcharge": 2.5,
    }

def make_raw_test_df(spark, records):
    """
    Build synthetic test records with explicit TIMESTAMP_NTZ.

    Convert Python datetime values into timestamp strings
    before Spark infers the schema, preventing accidental
    timezone conversions.
    """

    timestamp_columns = (
        "tpep_pickup_datetime",
        "tpep_dropoff_datetime",
    )

    normalized_records = []

    for original in records:
        record = dict(original)

        for column_name in timestamp_columns:
            value = record.get(column_name)

            if value is not None:
                record[column_name] = value.isoformat(
                    sep=" "
                )

        normalized_records.append(record)

    df = spark.createDataFrame(normalized_records)

    for column_name in timestamp_columns:
        df = df.withColumn(
            column_name,
            F.to_timestamp_ntz(F.col(column_name)),
        )

    for column_name in timestamp_columns:
        actual_type = (
            df.schema[column_name]
            .dataType.simpleString()
        )

        assert actual_type == "timestamp_ntz", (
            f"{column_name}: expected timestamp_ntz, "
            f"got {actual_type}"
        )

    return df


def test_january_2023_airport_fee_name(
    spark,
):
    row = make_raw_row()

    row.pop(
        "tpep_pickup_datetime"
    )
    row.pop(
        "tpep_dropoff_datetime"
    )

    row[
        "tpep_pickup_datetime"
    ] = datetime(
        2023,
        1,
        10,
        10,
        0,
        0,
    )

    row[
        "tpep_dropoff_datetime"
    ] = datetime(
        2023,
        1,
        10,
        10,
        15,
        0,
    )

    row["airport_fee"] = 1.25

    raw_df = make_raw_test_df(spark,
        [row]
    )

    result = (
        canonicalize_trip_schema(
            raw_df,
            source_year=2023,
            source_month=1,
            source_file=(
                "yellow_tripdata_2023-01.parquet"
            ),
        )
        .first()
        .asDict()
    )

    assert result["airport_fee"] == 1.25
    assert (
        result["cbd_congestion_fee"]
        is None
    )


def test_2025_schema_includes_cbd_fee(
    spark,
):
    row = make_raw_row()

    row["Airport_fee"] = 1.75
    row["cbd_congestion_fee"] = 0.75

    raw_df = make_raw_test_df(spark,
        [row]
    )

    result = (
        canonicalize_trip_schema(
            raw_df,
            source_year=2025,
            source_month=1,
            source_file=(
                "yellow_tripdata_2025-01.parquet"
            ),
        )
        .first()
        .asDict()
    )

    assert result["airport_fee"] == 1.75
    assert (
        result["cbd_congestion_fee"]
        == 0.75
    )


def test_quality_flags_and_eligibility(
    spark,
):
    valid = make_raw_row()
    valid["Airport_fee"] = 1.25
    valid["cbd_congestion_fee"] = 0.75

    bad_duration = dict(valid)
    bad_duration[
        "tpep_dropoff_datetime"
    ] = datetime(
        2025,
        1,
        10,
        9,
        55,
        0,
    )

    bad_location = dict(valid)
    bad_location["PULocationID"] = 999
    bad_location["trip_distance"] = 0.0

    raw_df = make_raw_test_df(spark,
        [
            valid,
            bad_duration,
            bad_location,
        ]
    )

    canonical = (
        canonicalize_trip_schema(
            raw_df,
            source_year=2025,
            source_month=1,
            source_file=(
                "yellow_tripdata_2025-01.parquet"
            ),
        )
    )

    result = (
        add_quality_flags(
            canonical,
            valid_location_ids=[
                1,
                2,
                3,
            ],
        )
        .orderBy(
            "PULocationID",
            "trip_distance",
        )
        .collect()
    )

    valid_rows = [
        row
        for row in result
        if (
            row.PULocationID == 1
            and row.trip_distance == 2.5
            and row.qc_trip_duration_seconds
            > 0
        )
    ]

    assert len(valid_rows) == 1
    assert valid_rows[0].is_demand_eligible
    assert valid_rows[0].is_travel_eligible

    invalid_duration_rows = [
        row
        for row in result
        if row.quality_nonpositive_duration
    ]

    assert (
        len(invalid_duration_rows)
        == 1
    )
    assert (
        invalid_duration_rows[0]
        .is_demand_eligible
    )
    assert not (
        invalid_duration_rows[0]
        .is_travel_eligible
    )

    invalid_location_rows = [
        row
        for row in result
        if row.PULocationID == 999
    ]

    assert len(
        invalid_location_rows
    ) == 1

    assert (
        invalid_location_rows[0]
        .quality_invalid_pickup_location
    )

    assert (
        invalid_location_rows[0]
        .quality_zero_trip_distance
    )

    assert not (
        invalid_location_rows[0]
        .is_demand_eligible
    )

    assert not (
        invalid_location_rows[0]
        .is_travel_eligible
    )


def test_exact_duplicate_removal(
    spark,
):
    row = make_raw_row()
    row["Airport_fee"] = 1.25
    row["cbd_congestion_fee"] = 0.75

    raw_df = make_raw_test_df(spark,
        [
            row,
            row,
        ]
    )

    canonical = (
        canonicalize_trip_schema(
            raw_df,
            source_year=2025,
            source_month=1,
            source_file=(
                "yellow_tripdata_2025-01.parquet"
            ),
        )
    )

    deduplicated = (
        drop_exact_duplicates(canonical)
    )

    assert canonical.count() == 2
    assert deduplicated.count() == 1

def test_additional_quality_rules(
    spark,
):
    base = make_raw_row()
    base["Airport_fee"] = 1.25
    base["cbd_congestion_fee"] = 0.75

    outside_period = dict(base)
    outside_period["VendorID"] = 101
    outside_period[
        "tpep_pickup_datetime"
    ] = datetime(
        2022, 12, 31, 23, 30, 0
    )
    outside_period[
        "tpep_dropoff_datetime"
    ] = datetime(
        2022, 12, 31, 23, 45, 0
    )

    month_mismatch = dict(base)
    month_mismatch["VendorID"] = 102
    month_mismatch[
        "tpep_pickup_datetime"
    ] = datetime(
        2025, 2, 10, 10, 0, 0
    )
    month_mismatch[
        "tpep_dropoff_datetime"
    ] = datetime(
        2025, 2, 10, 10, 15, 0
    )

    missing_pickup = dict(base)
    missing_pickup["VendorID"] = 103
    missing_pickup[
        "tpep_pickup_datetime"
    ] = None

    missing_dropoff = dict(base)
    missing_dropoff["VendorID"] = 104
    missing_dropoff[
        "tpep_dropoff_datetime"
    ] = None

    negative_distance = dict(base)
    negative_distance["VendorID"] = 105
    negative_distance["trip_distance"] = -1.0

    missing_distance = dict(base)
    missing_distance["VendorID"] = 106
    missing_distance["trip_distance"] = None

    invalid_dropoff = dict(base)
    invalid_dropoff["VendorID"] = 107
    invalid_dropoff["DOLocationID"] = 999

    raw_df = make_raw_test_df(spark,
        [
            outside_period,
            month_mismatch,
            missing_pickup,
            missing_dropoff,
            negative_distance,
            missing_distance,
            invalid_dropoff,
        ]
    )

    canonical = canonicalize_trip_schema(
        raw_df,
        source_year=2025,
        source_month=1,
        source_file=(
            "yellow_tripdata_2025-01.parquet"
        ),
    )

    result = add_quality_flags(
        canonical,
        valid_location_ids=[1, 2, 3],
    )

    rows = {
        row.VendorID: row
        for row in result.collect()
    }

    assert (
        rows[101]
        .quality_pickup_outside_project_period
    )
    assert (
        rows[101]
        .quality_pickup_month_mismatch
    )
    assert not rows[101].is_demand_eligible
    assert not rows[101].is_travel_eligible

    assert (
        rows[102]
        .quality_pickup_month_mismatch
    )
    assert not (
        rows[102]
        .quality_pickup_outside_project_period
    )
    assert rows[102].is_demand_eligible
    assert rows[102].is_travel_eligible

    assert (
        rows[103]
        .quality_missing_pickup_datetime
    )
    assert not rows[103].is_demand_eligible
    assert not rows[103].is_travel_eligible

    assert (
        rows[104]
        .quality_missing_dropoff_datetime
    )
    assert rows[104].is_demand_eligible
    assert not rows[104].is_travel_eligible

    assert (
        rows[105]
        .quality_negative_trip_distance
    )
    assert rows[105].is_demand_eligible
    assert not rows[105].is_travel_eligible

    assert (
        rows[106]
        .quality_missing_trip_distance
    )
    assert rows[106].is_demand_eligible
    assert not rows[106].is_travel_eligible

    assert (
        rows[107]
        .quality_invalid_dropoff_location
    )
    assert rows[107].is_demand_eligible
    assert not rows[107].is_travel_eligible