"""Independently audit the full Phase 3 Parquet datasets."""

import csv
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


ROOT = Path(__file__).resolve().parents[1]

TRIPS_PATH = ROOT / "data/analytical/trip_features"
HOURS_PATH = ROOT / "data/analytical/zone_hour_demand"
PHASE2_COUNTS = ROOT / "docs/phase2_monthly_counts.csv"

EXPECTED_TRIPS = 128_202_541
EXPECTED_PICKUPS = 128_202_394
EXPECTED_TRAVEL = 124_713_271
EXPECTED_HOURS = 6_970_560
EXPECTED_ZONES = 265


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def main():
    require(TRIPS_PATH.is_dir(), "Trip features are missing")
    require(HOURS_PATH.is_dir(), "Zone-hour demand is missing")
    require(PHASE2_COUNTS.is_file(), "Phase 2 report missing")

    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    spark = (
        SparkSession.builder
        .appName("COMP644-Phase3-Independent-Audit")
        .master("local[4]")
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        trips = spark.read.parquet(str(TRIPS_PATH))
        hours = spark.read.parquet(str(HOURS_PATH))

        print("=== TRIP FEATURES SCHEMA ===")
        trips.printSchema()

        print("=== ZONE-HOUR SCHEMA ===")
        hours.printSchema()

        require(
            trips.schema["tpep_pickup_datetime"]
            .dataType.simpleString() == "timestamp_ntz",
            "Trip pickup timestamp has an unexpected type",
        )

        require(
            hours.schema["pickup_hour"]
            .dataType.simpleString() == "timestamp_ntz",
            "Hourly pickup timestamp has an unexpected type",
        )

        print("=== TRIP COUNTS ===")

        trip_stats = trips.agg(
            F.count("*").alias("rows"),
            F.sum(
                F.col("is_demand_eligible").cast("long")
            ).alias("eligible_pickups"),
            F.sum(
                F.col("is_travel_eligible").cast("long")
            ).alias("eligible_travel"),
            F.sum(
                F.when(
                    F.col("is_demand_eligible")
                    & F.col("pickup_zone").isNull(),
                    1,
                ).otherwise(0)
            ).alias("missing_pickup_geography"),
            F.sum(
                F.when(
                    F.col("is_travel_eligible")
                    & F.col("dropoff_zone").isNull(),
                    1,
                ).otherwise(0)
            ).alias("missing_dropoff_geography"),
        ).first()

        print(trip_stats)

        require(
            trip_stats.rows == EXPECTED_TRIPS,
            "Full trip count differs from Phase 2",
        )

        require(
            trip_stats.eligible_pickups == EXPECTED_PICKUPS,
            "Demand eligibility count differs from Phase 2",
        )

        require(
            trip_stats.eligible_travel == EXPECTED_TRAVEL,
            "Travel eligibility count differs from Phase 2",
        )

        require(
            trip_stats.missing_pickup_geography == 0,
            "Eligible pickup geography is missing",
        )

        require(
            trip_stats.missing_dropoff_geography == 0,
            "Eligible drop-off geography is missing",
        )

        print("=== SOURCE MONTH RECONCILIATION ===")

        with PHASE2_COUNTS.open(
            newline="", encoding="utf-8"
        ) as file:
            expected_months = {
                (
                    int(row["year"]),
                    int(row["month"]),
                ): int(row["after_rows"])
                for row in csv.DictReader(file)
            }

        actual_months = {
            (int(row.source_year), int(row.source_month)):
                int(row["count"])
            for row in (
                trips
                .groupBy("source_year", "source_month")
                .count()
                .collect()
            )
        }

        require(
            len(expected_months) == 36,
            "Phase 2 report does not contain 36 months",
        )

        require(
            actual_months == expected_months,
            "Source-month trip counts do not match Phase 2",
        )

        print("All 36 source months reconciled.")

        print("=== ZONE-HOUR COUNTS ===")

        hour_stats = hours.agg(
            F.count("*").alias("rows"),
            F.sum("pickup_count").alias("pickups"),
            F.min("pickup_hour").alias("first_hour"),
            F.max("pickup_hour").alias("last_hour"),
            F.countDistinct("PULocationID").alias("zones"),
            F.sum(
                F.when(
                    F.col("pickup_count") == 0, 1
                ).otherwise(0)
            ).alias("zero_hours"),
        ).first()

        print(hour_stats)

        require(
            hour_stats.rows == EXPECTED_HOURS,
            "Incorrect number of zone-hour rows",
        )

        require(
            hour_stats.pickups == EXPECTED_PICKUPS,
            "Aggregated demand total does not reconcile",
        )

        require(
            hour_stats.zones == EXPECTED_ZONES,
            "Incorrect number of pickup zones",
        )

        require(
            str(hour_stats.first_hour) == "2023-01-01 00:00:00",
            "Unexpected first calendar hour",
        )

        require(
            str(hour_stats.last_hour) == "2025-12-31 23:00:00",
            "Unexpected final calendar hour",
        )

        print("=== NEGATIVE AND NULL COUNT CHECK ===")

        invalid_counts = hours.filter(
            F.col("pickup_count").isNull()
            | (F.col("pickup_count") < 0)
        ).limit(1).count()

        require(
            invalid_counts == 0,
            "NULL or negative pickup count detected",
        )

        print("=== UNIQUE ZONE-HOUR CHECK ===")

        duplicate_keys = (
            hours
            .groupBy("PULocationID", "pickup_hour")
            .count()
            .filter(F.col("count") > 1)
            .limit(1)
            .count()
        )

        require(
            duplicate_keys == 0,
            "Duplicate zone-hour key detected",
        )

        print("=== MONTH-BOUNDARY WINDOW CHECK ===")

        jan = (
            hours
            .filter(
                "pickup_hour = "
                "TIMESTAMP_NTZ'2023-01-31 23:00:00'"
            )
            .select(
                "PULocationID",
                F.col("pickup_count").alias("jan_last"),
            )
        )

        feb = (
            hours
            .filter(
                "pickup_hour = "
                "TIMESTAMP_NTZ'2023-02-01 00:00:00'"
            )
            .select(
                "PULocationID",
                "previous_hour_demand",
            )
        )

        joined = jan.join(feb, "PULocationID", "inner")

        require(
            jan.count() == EXPECTED_ZONES,
            "Missing January boundary rows",
        )

        require(
            feb.count() == EXPECTED_ZONES,
            "Missing February boundary rows",
        )

        require(
            joined.count() == EXPECTED_ZONES,
            "Incomplete boundary comparison",
        )

        wrong_lags = joined.filter(
            ~F.col("previous_hour_demand").eqNullSafe(
                F.col("jan_last")
            )
        ).count()

        require(
            wrong_lags == 0,
            "Historical lag is incorrect at month boundary",
        )

        print("=== EXAMPLE TRIP FEATURES ===")

        trips.select(
            "PULocationID",
            "pickup_zone",
            "pickup_hour",
            "trip_duration_minutes",
            "average_trip_speed_mph",
        ).show(5, truncate=False)

        print("=== EXAMPLE ZONE-HOUR ROWS ===")

        hours.select(
            "PULocationID",
            "pickup_hour",
            "pickup_count",
            "previous_hour_demand",
            "previous_24h_mean",
        ).show(5, truncate=False)

        print("=" * 64)
        print("INDEPENDENT PHASE 3 AUDIT PASSED")
        print("=" * 64)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()