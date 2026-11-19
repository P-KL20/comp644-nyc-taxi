"""Run full Phase 5 zone K-Means (descriptive, 2023-2025)."""
import argparse
import csv
import math
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from nyc_taxi.clustering import (  # noqa: E402
    CLUSTER_FEATURES, build_zone_profiles, prepare_features, compare_k,
)


def save_csv(path, fields, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--master", default="local[4]")
    ap.add_argument("--expected-zones", type=int, default=265)
    args = ap.parse_args()
    spark = (SparkSession.builder.appName("COMP644-Phase5-Clustering")
             .master(args.master).config("spark.driver.memory", "4g")
             .config("spark.sql.shuffle.partitions", "64")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        demand_dir = ROOT / "data/analytical/zone_hour_demand"
        trip_dir = ROOT / "data/analytical/trip_features"
        for path in (demand_dir, trip_dir):
            if not path.is_dir():
                raise FileNotFoundError(f"Missing local Phase 3 artifact: {path}")
        demand = spark.read.parquet(str(demand_dir))
        trips = spark.read.parquet(str(trip_dir))
        profiles = build_zone_profiles(demand, trips).cache()
        count = profiles.count()
        if count != args.expected_zones:
            raise AssertionError(f"Expected {args.expected_zones} zones, got {count}")
        n_pickups = profiles.agg(F.sum("total_pickups").alias("n")).first()["n"]
        if args.expected_zones == 265 and n_pickups != 128202394:
            raise AssertionError(f"Phase 3 count mismatch: expected 128202394, got {n_pickups}")
        print(f"Profiles: {count} zones, {n_pickups} total recorded pickups")
        prepared, scaler = prepare_features(profiles)
        prepared = prepared.cache()
        prepared.count()
        results = compare_k(prepared)
        records = [dict(k=r["k"], silhouette=r["silhouette"],
                        occupied_clusters=r["occupied_clusters"])
                   for r in results]
        for r in records:
            print(r)
            if (not math.isfinite(r["silhouette"]) or
                not -1.000001 <= r["silhouette"] <= 1.000001):
                raise AssertionError(f"Invalid silhouette metric: {r}")
        valid = [r for r in results if r["occupied_clusters"] == r["k"]]
        if not valid:
            raise RuntimeError("No K-Means candidate occupied all requested clusters")
        chosen = max(valid, key=lambda r: r["silhouette"])
        print(f"Highest-silhouette candidate: k={chosen['k']} "
              f"score={chosen['silhouette']:.6f}; also review interpretability")
        predicted = chosen["model"].transform(prepared)
        lookup_file = ROOT / "data/reference/taxi_zone_lookup.csv"
        if not lookup_file.is_file():
            raise FileNotFoundError(f"Taxi Zone lookup missing: {lookup_file}")
        lookup = spark.read.option("header", True).csv(str(lookup_file)).select(
            F.col("LocationID").cast("long").alias("PULocationID"),
            F.col("Borough").alias("pickup_borough"),
            F.col("Zone").alias("pickup_zone"),
        )
        labeled = predicted.join(F.broadcast(lookup), ["PULocationID"], "left")
        wanted = ["PULocationID", "pickup_borough", "pickup_zone",
                  "total_pickups", "zone_hour_rows", "travel_trips",
                  "duration_was_missing", "median_trip_duration_minutes",
                  "cluster"] + CLUSTER_FEATURES
        rows = [r.asDict() for r in labeled.select(*wanted)
                .orderBy("PULocationID").collect()]  # 265 small rows only
        if any(r["pickup_borough"] is None for r in rows):
            raise AssertionError("Unmatched pickup zone in cluster output")
        summary = labeled.groupBy("cluster").agg(
            F.count("*").alias("zones"),
            F.sum("total_pickups").alias("total_pickups"),
            F.avg("mean_hourly_pickups").alias("mean_of_zone_hourly_means"),
            F.avg("median_trip_duration_minutes_filled")
             .alias("mean_of_zone_median_durations"),
            F.avg("weekend_pickup_share").alias("mean_zone_weekend_share"),
        ).orderBy("cluster")
        summary_rows = [r.asDict() for r in summary.collect()]
        save_csv(ROOT / "docs/phase5_zone_clusters.csv", wanted, rows)
        save_csv(ROOT / "docs/phase5_kmeans_scores.csv",
                 ["k", "silhouette", "occupied_clusters"], records)
        summary_fields = ["cluster", "zones", "total_pickups",
                          "mean_of_zone_hourly_means",
                          "mean_of_zone_median_durations", "mean_zone_weekend_share"]
        save_csv(ROOT / "docs/phase5_cluster_summary.csv",
                 summary_fields, summary_rows)
        (ROOT / "outputs/models").mkdir(parents=True, exist_ok=True)
        scaler.write().overwrite().save(str(ROOT / "outputs/models/phase5_zone_scaler"))
        chosen["model"].write().overwrite().save(
            str(ROOT / "outputs/models/phase5_kmeans_model"))
        print("Saved K-Means scores, zone assignments and Spark models.")
        prepared.unpersist()
        profiles.unpersist()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
