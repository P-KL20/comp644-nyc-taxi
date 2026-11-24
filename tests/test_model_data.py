"""Phase 5 targeted synthetic tests. Uses existing tests/conftest.py fixture."""
from datetime import datetime, timedelta
import math

from pyspark.sql import functions as F
from nyc_taxi.demand_model import (
    FEATURE_COLUMNS, verify_input_columns, period_split,
    build_training_profile, make_model_frame, training_baseline,
    baseline_predict, regression_metrics, rf_training_sample,
)
from nyc_taxi.clustering import build_zone_profiles, prepare_features, compare_k


def demand_fixture(spark):
    rows = []
    start = datetime(2024, 6, 30, 22)
    for i in range(6):
        dt = start + timedelta(hours=i)
        for zone in [1, 2]:
            n = (zone * 10) + i
            rows.append((zone, dt, n, None if i == 0 else (zone * 10) + i - 1,
                         None if i == 0 else float((zone * 10) + i - 1),
                         dt.hour, dt.weekday(), dt.month, dt.weekday() >= 5))
    return spark.createDataFrame(rows, "PULocationID long, pickup_hour timestamp_ntz, "
        "pickup_count long, previous_hour_demand long, previous_24h_mean double, "
        "hour_of_day int, day_of_week int, pickup_month int, is_weekend boolean")


def test_period_split_cuts_at_midnight(phase3_spark):
    parts = period_split(demand_fixture(phase3_spark))
    assert parts["train"].count() == 4  # 2 zones x June 30 22/23
    assert parts["validation"].count() == 8  # 2 zones x July 1 00..03
    assert parts["test"].count() == 0


def test_no_current_hour_in_features(phase3_spark):
    df = demand_fixture(phase3_spark).withColumn("trailing_24h_mean", F.lit(999.0))
    verify_input_columns(df)
    assert "pickup_count" not in FEATURE_COLUMNS
    assert "trailing_24h_mean" not in FEATURE_COLUMNS
    # Historical windows used must be strictly previous-hour/previous-24h.
    profile, avg = build_training_profile(df)
    x = make_model_frame(df, profile, avg, for_training=True)
    assert x.filter(F.isnan("hour_sin") | F.isnan("hour_cos") |
                    F.col("hour_sin").isNull() | F.col("hour_cos").isNull()).count() == 0
    assert x.filter(F.col("zone_training_mean").isNull()).count() == 0
    assert x.filter(F.col("first_history_missing") == 1).count() == 2


def test_leave_one_out_and_baseline(phase3_spark):
    df = demand_fixture(phase3_spark)
    profile, avg = build_training_profile(df)
    x = make_model_frame(df, profile, avg, for_training=True)
    original = x.where((F.col("PULocationID") == 1) &
        (F.col("pickup_hour") == F.expr("TIMESTAMP_NTZ'2024-06-30 22:00:00'"))).first()
    # Zone 1 counts 10..15 => leave-one-out mean for 10 = 13.
    assert math.isclose(original.zone_training_mean, 13.0)
    pred = baseline_predict(df, training_baseline(df), avg)
    result = regression_metrics(pred)
    assert result["rows"] == 12
    assert result["mae"] >= 0
    assert result["rmse"] >= result["mae"] - 1e-8
    assert rf_training_sample(df, 100).count() == df.count()


def test_zone_profiles_and_kmeans(phase3_spark):
    # Four deliberately distinct zones; test one-row-per-zone and finite features.
    rows = []
    for zone in range(1, 7):
        for hour in range(48):
            rows.append((zone, (zone - 1) * (hour + 1), hour % 24, hour > 23))
    demand = phase3_spark.createDataFrame(
        rows, "PULocationID long, pickup_count long, hour_of_day int, is_weekend boolean")
    trips = phase3_spark.createDataFrame(
        [(z, True, float(z * 5 + j)) for z in range(1, 7) for j in range(3)],
        "PULocationID long, is_travel_eligible boolean, trip_duration_minutes double")
    profiles = build_zone_profiles(demand, trips)
    assert profiles.count() == 6
    prepared, _ = prepare_features(profiles)
    assert prepared.count() == 6
    candidate = compare_k(prepared, range(2, 4))
    assert len(candidate) == 2
    assert all(math.isfinite(c["silhouette"]) for c in candidate)
