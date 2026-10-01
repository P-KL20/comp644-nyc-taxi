from __future__ import annotations

from typing import Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


PROJECT_START = "2023-01-01 00:00:00"
PROJECT_END = "2026-01-01 00:00:00"


CANONICAL_SOURCE_COLUMNS = [
    "VendorID",
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "RatecodeID",
    "store_and_fwd_flag",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "extra",
    "mta_tax",
    "tip_amount",
    "tolls_amount",
    "improvement_surcharge",
    "total_amount",
    "congestion_surcharge",
    "airport_fee",
    "cbd_congestion_fee",
]


DEDUPE_KEY_COLUMNS = CANONICAL_SOURCE_COLUMNS + [
    "source_file",
]


QUALITY_FLAG_COLUMNS = [
    "quality_missing_pickup_datetime",
    "quality_missing_dropoff_datetime",
    "quality_pickup_outside_project_period",
    "quality_pickup_month_mismatch",
    "quality_nonpositive_duration",
    "quality_missing_trip_distance",
    "quality_negative_trip_distance",
    "quality_zero_trip_distance",
    "quality_invalid_pickup_location",
    "quality_invalid_dropoff_location",
]


def _column_or_null(
    df: DataFrame,
    column_name: str,
    data_type: str,
):
    if column_name in df.columns:
        return F.col(column_name).cast(data_type)

    return F.lit(None).cast(data_type)


def canonicalize_trip_schema(
    df: DataFrame,
    source_year: int,
    source_month: int,
    source_file: str,
) -> DataFrame:
    """
    Convert one raw monthly Yellow Taxi DataFrame to the
    project's canonical Phase 2 schema.

    Raw files are not modified.
    """

    if "Airport_fee" in df.columns:
        airport_fee = F.col("Airport_fee").cast("double")
    elif "airport_fee" in df.columns:
        airport_fee = F.col("airport_fee").cast("double")
    else:
        airport_fee = F.lit(None).cast("double")

    cbd_congestion_fee = _column_or_null(
        df,
        "cbd_congestion_fee",
        "double",
    )

    return df.select(
        _column_or_null(
            df,
            "VendorID",
            "long",
        ).alias("VendorID"),

        _column_or_null(
            df,
            "tpep_pickup_datetime",
            "timestamp_ntz",
        ).alias("tpep_pickup_datetime"),

        _column_or_null(
            df,
            "tpep_dropoff_datetime",
            "timestamp_ntz",
        ).alias("tpep_dropoff_datetime"),

        _column_or_null(
            df,
            "passenger_count",
            "double",
        ).alias("passenger_count"),

        _column_or_null(
            df,
            "trip_distance",
            "double",
        ).alias("trip_distance"),

        _column_or_null(
            df,
            "RatecodeID",
            "double",
        ).alias("RatecodeID"),

        _column_or_null(
            df,
            "store_and_fwd_flag",
            "string",
        ).alias("store_and_fwd_flag"),

        _column_or_null(
            df,
            "PULocationID",
            "long",
        ).alias("PULocationID"),

        _column_or_null(
            df,
            "DOLocationID",
            "long",
        ).alias("DOLocationID"),

        _column_or_null(
            df,
            "payment_type",
            "long",
        ).alias("payment_type"),

        _column_or_null(
            df,
            "fare_amount",
            "double",
        ).alias("fare_amount"),

        _column_or_null(
            df,
            "extra",
            "double",
        ).alias("extra"),

        _column_or_null(
            df,
            "mta_tax",
            "double",
        ).alias("mta_tax"),

        _column_or_null(
            df,
            "tip_amount",
            "double",
        ).alias("tip_amount"),

        _column_or_null(
            df,
            "tolls_amount",
            "double",
        ).alias("tolls_amount"),

        _column_or_null(
            df,
            "improvement_surcharge",
            "double",
        ).alias("improvement_surcharge"),

        _column_or_null(
            df,
            "total_amount",
            "double",
        ).alias("total_amount"),

        _column_or_null(
            df,
            "congestion_surcharge",
            "double",
        ).alias("congestion_surcharge"),

        airport_fee.alias("airport_fee"),

        cbd_congestion_fee.alias(
            "cbd_congestion_fee"
        ),

        F.lit(source_year)
        .cast("int")
        .alias("source_year"),

        F.lit(source_month)
        .cast("int")
        .alias("source_month"),

        F.lit(source_file)
        .cast("string")
        .alias("source_file"),
    )


def add_quality_flags(
    df: DataFrame,
    valid_location_ids: Sequence[int],
) -> DataFrame:
    """
    Add Phase 2 quality indicators.

    Extreme positive distances/durations are not automatically
    removed here. Phase 4 EDA will evaluate empirical outliers.
    """

    valid_location_ids = [
        int(value)
        for value in valid_location_ids
    ]

    if not valid_location_ids:
        raise ValueError(
            "valid_location_ids cannot be empty."
        )

    project_start = (
        F.lit(PROJECT_START)
        .cast("timestamp_ntz")
    )

    project_end = (
        F.lit(PROJECT_END)
        .cast("timestamp_ntz")
    )

    pickup = F.col("tpep_pickup_datetime")
    dropoff = F.col("tpep_dropoff_datetime")

    duration_seconds = F.expr(
        "timestampdiff("
        "SECOND, "
        "tpep_pickup_datetime, "
        "tpep_dropoff_datetime"
        ")"
    )

    pickup_in_scope = (
        pickup.isNotNull()
        & (pickup >= project_start)
        & (pickup < project_end)
    )

    invalid_pickup_location = (
        F.col("PULocationID").isNull()
        | ~F.col("PULocationID").isin(
            *valid_location_ids
        )
    )

    invalid_dropoff_location = (
        F.col("DOLocationID").isNull()
        | ~F.col("DOLocationID").isin(
            *valid_location_ids
        )
    )

    result = (
        df
        .withColumn(
            "qc_trip_duration_seconds",
            duration_seconds,
        )
        .withColumn(
            "quality_missing_pickup_datetime",
            pickup.isNull(),
        )
        .withColumn(
            "quality_missing_dropoff_datetime",
            dropoff.isNull(),
        )
        .withColumn(
            "quality_pickup_outside_project_period",
            pickup.isNotNull()
            & ~pickup_in_scope,
        )
        .withColumn(
            "quality_pickup_month_mismatch",
            pickup.isNotNull()
            & (
                (F.year(pickup)
                 != F.col("source_year"))
                | (
                    F.month(pickup)
                    != F.col("source_month")
                )
            ),
        )
        .withColumn(
            "quality_nonpositive_duration",
            F.col(
                "qc_trip_duration_seconds"
            ).isNotNull()
            & (
                F.col(
                    "qc_trip_duration_seconds"
                )
                <= 0
            ),
        )
        .withColumn(
            "quality_missing_trip_distance",
            F.col("trip_distance").isNull(),
        )
        .withColumn(
            "quality_negative_trip_distance",
            F.col("trip_distance").isNotNull()
            & (F.col("trip_distance") < 0),
        )
        .withColumn(
            "quality_zero_trip_distance",
            F.col("trip_distance").isNotNull()
            & (F.col("trip_distance") == 0),
        )
        .withColumn(
            "quality_invalid_pickup_location",
            invalid_pickup_location,
        )
        .withColumn(
            "quality_invalid_dropoff_location",
            invalid_dropoff_location,
        )
    )

    result = result.withColumn(
        "is_demand_eligible",
        pickup_in_scope
        & ~F.col(
            "quality_invalid_pickup_location"
        ),
    )

    result = result.withColumn(
        "is_travel_eligible",
        F.col("is_demand_eligible")
        & dropoff.isNotNull()
        & (
            F.col("qc_trip_duration_seconds")
            > 0
        )
        & F.col("trip_distance").isNotNull()
        & (F.col("trip_distance") > 0)
        & ~F.col(
            "quality_invalid_dropoff_location"
        ),
    )

    issue_count = None

    for flag_name in QUALITY_FLAG_COLUMNS:
        value = F.col(flag_name).cast("int")

        if issue_count is None:
            issue_count = value
        else:
            issue_count = issue_count + value

    result = result.withColumn(
        "quality_issue_count",
        issue_count,
    )

    result = result.withColumn(
        "quality_any_issue",
        F.col("quality_issue_count") > 0,
    )

    return result


def drop_exact_duplicates(
    df: DataFrame,
) -> DataFrame:
    """
    Remove exact duplicate records within the same raw source file.

    The monthly source filename is part of the duplicate key so
    provenance remains deterministic.
    """

    return df.dropDuplicates(
        DEDUPE_KEY_COLUMNS
    )