"""Phase 3 Taxi Zone enrichment using Spark broadcast joins."""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F, types as T


ZONE_SCHEMA = T.StructType([
    T.StructField("LocationID", T.LongType(), True),
    T.StructField("Borough", T.StringType(), True),
    T.StructField("Zone", T.StringType(), True),
    T.StructField("service_zone", T.StringType(), True),
])


def load_zones(
    spark: SparkSession,
    csv_path: str,
) -> DataFrame:
    """Load the TLC lookup and validate its primary key."""

    zones = (
        spark.read
        .option("header", True)
        .schema(ZONE_SCHEMA)
        .csv(csv_path)
    )

    if zones.filter(
        F.col("LocationID").isNull()
    ).limit(1).count() > 0:
        raise ValueError("NULL Taxi Zone LocationID")

    duplicate_ids = (
        zones.groupBy("LocationID")
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicate_ids.limit(1).count() > 0:
        raise ValueError("Duplicate Taxi Zone LocationIDs")

    if zones.limit(1).count() == 0:
        raise ValueError("Taxi Zone lookup is empty")

    return zones


def enrich_zones(
    trips: DataFrame,
    zones: DataFrame,
) -> DataFrame:
    """Attach pickup and drop-off location descriptions."""

    pickup = zones.select(
        F.col("LocationID").alias("_pu_id"),
        F.col("Borough").alias("pickup_borough"),
        F.col("Zone").alias("pickup_zone"),
        F.col("service_zone").alias("pickup_service_zone"),
    )

    dropoff = zones.select(
        F.col("LocationID").alias("_do_id"),
        F.col("Borough").alias("dropoff_borough"),
        F.col("Zone").alias("dropoff_zone"),
        F.col("service_zone").alias("dropoff_service_zone"),
    )

    return (
        trips.join(
            F.broadcast(pickup),
            F.col("PULocationID") == F.col("_pu_id"),
            "left",
        )
        .drop("_pu_id")
        .join(
            F.broadcast(dropoff),
            F.col("DOLocationID") == F.col("_do_id"),
            "left",
        )
        .drop("_do_id")
    )