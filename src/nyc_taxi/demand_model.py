"""Phase 5: leakage-aware one-hour-ahead Yellow Taxi pickup demand modeling.

At hour t, historical demand through hour t-1 is assumed observed. This is
rolling, one-step-ahead evaluation, NOT a fixed 2024 prediction of all of 2025.
"""
from __future__ import annotations

from math import pi
from pyspark.ml import Pipeline
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

FEATURE_COLUMNS = [
    "previous_hour_demand", "previous_24h_mean", "zone_training_mean",
    "hour_sin", "hour_cos", "dow_sin", "dow_cos",
    "month_sin", "month_cos", "is_weekend_int", "first_history_missing",
]
NEEDED_COLUMNS = {
    "PULocationID", "pickup_hour", "pickup_count", "previous_hour_demand",
    "previous_24h_mean", "hour_of_day", "day_of_week", "pickup_month",
    "is_weekend",
}


def verify_input_columns(df: DataFrame) -> None:
    missing = NEEDED_COLUMNS.difference(df.columns)
    if missing:
        raise ValueError(f"Missing zone-hour columns: {sorted(missing)}")
    # Avoid current-inclusive trailing_24h_mean: it contains pickup_count at t.
    if "trailing_24h_mean" in FEATURE_COLUMNS:
        raise AssertionError("Current-inclusive 24h average leaks the target")


def period_split(df: DataFrame) -> dict[str, DataFrame]:
    """Chronological boundaries fixed before model development."""
    t = F.col("pickup_hour")
    jul24 = F.expr("TIMESTAMP_NTZ'2024-07-01 00:00:00'")
    jan25 = F.expr("TIMESTAMP_NTZ'2025-01-01 00:00:00'")
    jan26 = F.expr("TIMESTAMP_NTZ'2026-01-01 00:00:00'")
    jan23 = F.expr("TIMESTAMP_NTZ'2023-01-01 00:00:00'")
    return {
        "train": df.where((t >= jan23) & (t < jul24)),
        "validation": df.where((t >= jul24) & (t < jan25)),
        "refit": df.where((t >= jan23) & (t < jan25)),
        "test": df.where((t >= jan25) & (t < jan26)),
    }


def build_training_profile(train: DataFrame) -> tuple[DataFrame, float]:
    """Zone target history learned from training only, never validation/test."""
    zone = train.groupBy("PULocationID").agg(
        F.sum("pickup_count").alias("zone_label_sum"),
        F.count("*").alias("zone_label_count"),
        F.avg("pickup_count").alias("zone_training_mean"),
    )
    global_mean = train.agg(F.avg("pickup_count").alias("m")).first()["m"]
    if global_mean is None:
        raise ValueError("Training period has no rows")
    return zone, float(global_mean)


def make_model_frame(data: DataFrame, zone_profile: DataFrame,
                     fallback_mean: float, *, for_training=False) -> DataFrame:
    verify_input_columns(data)
    # Broadcast is small: just 265 zones in the full project.
    x = data.join(F.broadcast(zone_profile), ["PULocationID"], "left")
    x = x.withColumn("first_history_missing",
                     F.col("previous_hour_demand").isNull().cast("double"))
    x = x.withColumn("previous_hour_demand",
                     F.coalesce(F.col("previous_hour_demand").cast("double"), F.lit(0.0)))
    x = x.withColumn("previous_24h_mean",
                     F.coalesce(F.col("previous_24h_mean").cast("double"), F.lit(0.0)))
    if for_training:
        # Leave-one-out training encoding: each row's own label cannot inflate
        # its zone-history feature. Validation/test use the frozen full profile.
        x = x.withColumn("zone_training_mean", F.when(
            F.col("zone_label_count") > 1,
            (F.col("zone_label_sum") - F.col("pickup_count")) /
            (F.col("zone_label_count") - F.lit(1))
        ).otherwise(F.lit(fallback_mean)))
    x = x.withColumn("zone_training_mean",
                     F.coalesce(F.col("zone_training_mean"), F.lit(fallback_mean)))
    x = x.withColumn("label", F.col("pickup_count").cast("double"))
    x = x.withColumn("is_weekend_int", F.col("is_weekend").cast("double"))
    for prefix, col, cycle in [
        ("hour", "hour_of_day", 24), ("dow", "day_of_week", 7),
        ("month", "pickup_month", 12),
    ]:
        # Months are 1..12; the phase origin is immaterial for sine+cosine.
        angle = F.lit(2.0 * pi / cycle) * F.col(col).cast("double")
        x = x.withColumn(f"{prefix}_sin", F.sin(angle))
        x = x.withColumn(f"{prefix}_cos", F.cos(angle))
    return x


def training_baseline(train: DataFrame) -> DataFrame:
    """Mean pickup count for each zone x weekday x hour, from training only."""
    return train.groupBy("PULocationID", "day_of_week", "hour_of_day").agg(
        F.avg("pickup_count").alias("historical_mean")
    )


def baseline_predict(data: DataFrame, profile: DataFrame,
                     fallback_mean: float) -> DataFrame:
    joined = data.join(F.broadcast(profile),
                       ["PULocationID", "day_of_week", "hour_of_day"], "left")
    return joined.withColumn("label", F.col("pickup_count").cast("double")) \
        .withColumn("prediction", F.coalesce(F.col("historical_mean"),
                                             F.lit(fallback_mean)).cast("double"))


def models():
    """Fixed initial configurations; tune only on validation, never test."""
    lr = Pipeline(stages=[
        VectorAssembler(inputCols=FEATURE_COLUMNS, outputCol="unscaled_features",
                        handleInvalid="error"),
        StandardScaler(inputCol="unscaled_features", outputCol="features",
                       withMean=False, withStd=True),
        LinearRegression(featuresCol="features", labelCol="label",
                         predictionCol="prediction", regParam=0.1,
                         elasticNetParam=0.0, maxIter=50),
    ])
    rf = Pipeline(stages=[
        VectorAssembler(inputCols=FEATURE_COLUMNS, outputCol="features",
                        handleInvalid="error"),
        RandomForestRegressor(featuresCol="features", labelCol="label",
                              predictionCol="prediction", numTrees=20,
                              maxDepth=8, maxBins=32, seed=644),
    ])
    return {"linear_regression": lr, "random_forest": rf}


def rf_training_sample(df: DataFrame, percent: int = 5) -> DataFrame:
    """Deterministic hash sample of training hours; zero hours remain eligible."""
    if not 1 <= percent <= 100:
        raise ValueError("percent must be in 1..100")
    return df.filter(F.pmod(F.xxhash64("PULocationID", "pickup_hour"),
                            F.lit(100)) < F.lit(percent))


def nonnegative(predictions: DataFrame) -> DataFrame:
    """No negative predicted count can be reported as a valid demand count."""
    return predictions.withColumn("prediction",
                                  F.greatest(F.col("prediction"), F.lit(0.0)))


def regression_metrics(predictions: DataFrame) -> dict:
    """All zone-hours weighted equally; includes explicit zero-count hours."""
    pred = nonnegative(predictions)
    agg = pred.agg(
        F.count("*").alias("rows"),
        F.avg(F.abs(F.col("label") - F.col("prediction"))).alias("mae"),
        F.sqrt(F.avg(F.pow(F.col("label") - F.col("prediction"), 2))).alias("rmse"),
        F.sum(F.when(F.col("label") == 0, 1).otherwise(0)).alias("zero_rows"),
    ).first()
    return {"rows": int(agg["rows"]), "mae": float(agg["mae"]),
            "rmse": float(agg["rmse"]), "zero_rows": int(agg["zero_rows"])}
