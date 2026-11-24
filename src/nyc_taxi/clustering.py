"""Phase 5 Spark MLlib taxi-zone descriptive clustering.

Clustering uses all 2023-2025 observations descriptively. Cluster outputs
MUST NOT be used as demand prediction features in the held-out 2025 test.
"""
from __future__ import annotations

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CLUSTER_FEATURES = [
    "mean_hourly_pickups", "stddev_hourly_pickups", "weekend_pickup_share",
    "evening_pickup_share", "overnight_pickup_share",
    "median_trip_duration_minutes_filled",
]


def build_zone_profiles(demand: DataFrame, trips: DataFrame) -> DataFrame:
    """One row per known pickup zone; zero-count zone-hours are included."""
    base = demand.groupBy("PULocationID").agg(
        F.count("*").alias("zone_hour_rows"),
        F.sum("pickup_count").alias("total_pickups"),
        F.avg("pickup_count").alias("mean_hourly_pickups"),
        F.stddev_pop("pickup_count").alias("stddev_hourly_pickups"),
        F.sum(F.when(F.col("is_weekend"), F.col("pickup_count"))
              .otherwise(0)).alias("weekend_pickups"),
        F.sum(F.when(F.col("hour_of_day").between(16, 19),
                     F.col("pickup_count")).otherwise(0)).alias("evening_pickups"),
        F.sum(F.when(F.col("hour_of_day").between(0, 5),
                     F.col("pickup_count")).otherwise(0)).alias("overnight_pickups"),
    )
    for part in ("weekend", "evening", "overnight"):
        base = base.withColumn(f"{part}_pickup_share",
            F.when(F.col("total_pickups") > 0,
                F.col(f"{part}_pickups") / F.col("total_pickups"))
            .otherwise(F.lit(0.0)))

    # Only valid, positive travel duration enters trip-duration summaries.
    # Median is more robust to the retained extreme positive trip values.
    duration = trips.where(F.col("is_travel_eligible") &
                           (F.col("trip_duration_minutes") > 0)) \
        .groupBy("PULocationID").agg(
            F.count("*").alias("travel_trips"),
            F.expr("percentile_approx(trip_duration_minutes, 0.5, 100)")
             .alias("median_trip_duration_minutes"),
        )
    result = base.join(duration, ["PULocationID"], "left")
    # Only a few of the 265 reference zones may lack valid travel trips.
    # Fill with the across-zone median and keep a missingness indicator.
    impute = result.agg(F.expr(
        "percentile_approx(median_trip_duration_minutes, 0.5, 100)"
    ).alias("value")).first()["value"]
    if impute is None:
        raise ValueError("No eligible travel durations exist for clustering")
    return result.withColumn("duration_was_missing",
                            F.col("median_trip_duration_minutes").isNull()) \
        .withColumn("median_trip_duration_minutes_filled",
                    F.coalesce(F.col("median_trip_duration_minutes"),
                               F.lit(float(impute))))


def prepare_features(zone_profiles: DataFrame):
    vectorizer = VectorAssembler(inputCols=CLUSTER_FEATURES,
                                 outputCol="raw_features", handleInvalid="error")
    assembled = vectorizer.transform(zone_profiles)
    scaler = StandardScaler(inputCol="raw_features", outputCol="features",
                            withStd=True, withMean=True).fit(assembled)
    return scaler.transform(assembled), scaler


def compare_k(prepared: DataFrame, values=range(2, 7)):
    evaluator = ClusteringEvaluator(featuresCol="features",
                                    predictionCol="cluster", metricName="silhouette",
                                    distanceMeasure="squaredEuclidean")
    candidates = []
    for k in values:
        km = KMeans(k=k, seed=644, maxIter=50, featuresCol="features",
                    predictionCol="cluster")
        model = km.fit(prepared)
        prediction = model.transform(prepared)
        score = float(evaluator.evaluate(prediction))
        occupied = prediction.select("cluster").distinct().count()
        candidates.append({"k": k, "silhouette": score,
                           "occupied_clusters": occupied, "model": model})
    return candidates
