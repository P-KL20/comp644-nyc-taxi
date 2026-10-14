"""Phase 3 zone-hour demand aggregation and window features."""

from datetime import datetime, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import Window, functions as F


def count_zone_hours(trips: DataFrame) -> DataFrame:
    """Count demand-eligible trips by zone and pickup hour."""

    return (
        trips.filter(F.col("is_demand_eligible"))
        .groupBy("PULocationID", "pickup_hour")
        .agg(
            F.count("*").cast("long").alias("pickup_count")
        )
    )


def month_hour_grid(
    spark: SparkSession,
    zones: DataFrame,
    year: int,
    month: int,
) -> DataFrame:
    """Generate all lookup zone x wall-clock hour combinations."""

    start = datetime(year, month, 1)
    following = datetime(
        year + (month == 12),
        month % 12 + 1,
        1,
    )
    end = following - timedelta(hours=1)

    hours = spark.range(1).select(
        F.explode(
            F.sequence(
                F.to_timestamp_ntz(
                    F.lit(start.strftime("%Y-%m-%d %H:%M:%S"))
                ),
                F.to_timestamp_ntz(
                    F.lit(end.strftime("%Y-%m-%d %H:%M:%S"))
                ),
                F.expr("INTERVAL 1 HOUR"),
            )
        ).alias("pickup_hour")
    )

    return (
        zones.select(
            F.col("LocationID").alias("PULocationID")
        )
        .crossJoin(hours)
    )


def fill_zero_hours(
    grid: DataFrame,
    observed: DataFrame,
) -> DataFrame:
    """Fill unobserved zone-hour combinations with count zero."""

    return (
        grid.join(
            observed,
            ["PULocationID", "pickup_hour"],
            "left",
        )
        .fillna({"pickup_count": 0})
    )


def attach_window_features(
    dense: DataFrame,
) -> DataFrame:
    """Calculate per-zone historical demand statistics."""

    ordered = (
        Window.partitionBy("PULocationID")
        .orderBy("pickup_hour")
    )

    current_24 = ordered.rowsBetween(-23, 0)
    prior_24 = ordered.rowsBetween(-24, -1)

    result = (
        dense.withColumn(
            "previous_hour_demand",
            F.lag("pickup_count", 1).over(ordered),
        )
        .withColumn(
            "trailing_24h_mean",
            F.avg("pickup_count").over(current_24),
        )
        .withColumn(
            "previous_24h_mean",
            F.avg("pickup_count").over(prior_24),
        )
        .withColumn(
            "hour_of_day",
            F.hour("pickup_hour"),
        )
        .withColumn(
            "day_of_week",
            F.pmod(
                F.dayofweek("pickup_hour") + F.lit(5),
                F.lit(7),
            ),
        )
    )

    return result.withColumn(
        "is_weekend",
        F.col("day_of_week") >= 5,
    )

def combine_source_month_counts(
    partial_counts: DataFrame,
) -> DataFrame:
    """
    Combine pickup counts from all source months.

    A pickup can be recorded in a source file whose
    month differs from the actual pickup calendar month.
    Partition the result by actual pickup time.
    """

    return (
        partial_counts
        .groupBy("PULocationID", "pickup_hour")
        .agg(
            F.sum("pickup_count")
            .cast("long")
            .alias("pickup_count")
        )
        .withColumn(
            "pickup_year",
            F.year("pickup_hour"),
        )
        .withColumn(
            "pickup_month",
            F.month("pickup_hour"),
        )
    )
