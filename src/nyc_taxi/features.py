"""Phase 3 analytical feature engineering."""

from pyspark.sql import DataFrame, functions as F


def add_trip_features(df: DataFrame) -> DataFrame:
    """Add calendar and travel-time features to curated trips."""

    pickup = F.col("tpep_pickup_datetime")
    duration = F.col("qc_trip_duration_seconds")
    travel_ok = F.col("is_travel_eligible") & (duration > 0)

    result = (
        df.withColumn(
            "pickup_hour",
            F.date_trunc("hour", pickup).cast("timestamp_ntz"),
        )
        .withColumn("pickup_date", F.to_date(pickup))
        .withColumn("pickup_year", F.year(pickup))
        .withColumn("pickup_month", F.month(pickup))
        .withColumn("hour_of_day", F.hour(pickup))
        .withColumn(
            "day_of_week",
            F.pmod(F.dayofweek(pickup) + F.lit(5), F.lit(7)),
        )
    )

    return (
        result.withColumn(
            "is_weekend",
            F.col("day_of_week") >= 5,
        )
        .withColumn(
            "trip_duration_minutes",
            F.when(
                travel_ok,
                duration.cast("double") / 60.0,
            ).otherwise(F.lit(None).cast("double")),
        )
        .withColumn(
            "average_trip_speed_mph",
            F.when(
                travel_ok,
                F.col("trip_distance") * 3600.0
                / duration.cast("double"),
            ).otherwise(F.lit(None).cast("double")),
        )
    )