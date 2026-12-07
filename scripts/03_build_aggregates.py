"""Phase 3: Build and validate NYC Taxi analytical Parquet."""

import argparse
import csv
import os
import sys
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession, functions as F


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from nyc_taxi.features import add_trip_features
from nyc_taxi.geography import load_zones, enrich_zones
from nyc_taxi.aggregation import (
    count_zone_hours,
    month_hour_grid,
    fill_zero_hours,
    attach_window_features,
    combine_source_month_counts,
)


CURATED = ROOT / "data/curated/trips"
LOOKUP = ROOT / "data/reference/taxi_zone_lookup.csv"
ANALYTICAL = ROOT / "data/analytical"
MONTHLY_COUNTS = ROOT / "docs/phase2_monthly_counts.csv"

EXPECTED_FULL_TRIPS = 128_202_541
EXPECTED_FULL_PICKUPS = 128_202_394
EXPECTED_FULL_TRAVEL = 124_713_271

KEEP_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "passenger_count",
    "trip_distance",
    "qc_trip_duration_seconds",
    "is_demand_eligible",
    "is_travel_eligible",
    "quality_any_issue",
    "quality_nonpositive_duration",
    "quality_zero_trip_distance",
    "quality_pickup_month_mismatch",
    "quality_pickup_outside_project_period",
    "source_file",
]


def check_fresh_outputs(paths):
    """Do not silently overwrite a previous analytical build."""
    for path in paths:
        if path.exists():
            raise RuntimeError(
                f"Output already exists: {path}\n"
                "Inspect previous results before intentionally "
                "removing generated Phase 3 output."
            )


def validate_source_months(features):
    """Compare written feature rows to the Phase 2 month report."""
    with MONTHLY_COUNTS.open(
        newline="", encoding="utf-8"
    ) as file:
        expected = {
            (int(row["year"]), int(row["month"])):
                int(row["after_rows"])
            for row in csv.DictReader(file)
        }

    actual = {
        (row.source_year, row.source_month): row["count"]
        for row in (
            features
            .groupBy("source_year", "source_month")
            .count()
            .collect()
        )
    }

    for key, count in actual.items():
        if key not in expected or expected[key] != count:
            raise AssertionError(
                f"Source month {key}: got {count}, "
                f"expected {expected.get(key)}"
            )

    return actual


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--sample",
        action="store_true",
        help="Build a January 2023 source-month sample.",
    )
    args = parser.parse_args()

    periods = (
        [(2023, 1)]
        if args.sample
        else [
            (year, month)
            for year in (2023, 2024, 2025)
            for month in range(1, 13)
        ]
    )

    base = (
        ANALYTICAL / "sample"
        if args.sample
        else ANALYTICAL
    )

    trips_out = base / "trip_features"
    demand_out = base / "zone_hour_demand"
    work = base / "_phase3_work"

    check_fresh_outputs([trips_out, demand_out, work])

    if not CURATED.is_dir():
        raise FileNotFoundError(CURATED)
    if not LOOKUP.is_file():
        raise FileNotFoundError(LOOKUP)
    if not MONTHLY_COUNTS.is_file():
        raise FileNotFoundError(MONTHLY_COUNTS)

    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    spark = (
        SparkSession.builder
        .appName("COMP644-Phase3-Analytical-Build")
        .master("local[4]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "64")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        zones = load_zones(spark, str(LOOKUP))
        zone_count = zones.count()
        print(f"Lookup zones: {zone_count}", flush=True)

        # ----------------------------------------------
        # STAGE A: Build trip features and partial counts
        # ----------------------------------------------
        for index, (year, month) in enumerate(periods, 1):
            source_path = (
                CURATED
                / f"source_year={year}"
                / f"source_month={month}"
            )

            if not source_path.is_dir():
                raise FileNotFoundError(source_path)

            print(
                f"[SOURCE {index}/{len(periods)}] "
                f"{year}-{month:02d}",
                flush=True,
            )

            # Explicitly restore directory partition keys.
            source = (
                spark.read.parquet(str(source_path))
                .select(*KEEP_COLUMNS)
                .withColumn(
                    "source_year", F.lit(year).cast("int")
                )
                .withColumn(
                    "source_month", F.lit(month).cast("int")
                )
            )

            features = add_trip_features(source)

            # Aggregate before geographic enrichment.
            partial = count_zone_hours(features)

            partial.write.mode("errorifexists").parquet(
                str(
                    work / "source_counts"
                    / f"source_{year}_{month:02d}"
                )
            )

            enriched = enrich_zones(features, zones)

            trip_columns = (
                KEEP_COLUMNS
                + [
                    "source_year",
                    "source_month",
                    "pickup_hour",
                    "pickup_date",
                    "pickup_year",
                    "pickup_month",
                    "hour_of_day",
                    "day_of_week",
                    "is_weekend",
                    "trip_duration_minutes",
                    "average_trip_speed_mph",
                    "pickup_borough",
                    "pickup_zone",
                    "pickup_service_zone",
                    "dropoff_borough",
                    "dropoff_zone",
                    "dropoff_service_zone",
                ]
            )

            enriched.select(*trip_columns).write.mode(
                "append"
            ).partitionBy(
                "source_year",
                "source_month",
            ).parquet(str(trips_out))

        # ----------------------------------------------
        # STAGE B: Combine source-month pickup counts
        # ----------------------------------------------
        partial_paths = sorted(
            (work / "source_counts").glob("source_*")
        )

        all_partials = spark.read.parquet(
            *[str(path) for path in partial_paths]
        )

        merged = combine_source_month_counts(all_partials)

        merged.write.mode("errorifexists").partitionBy(
            "pickup_year",
            "pickup_month",
        ).parquet(str(work / "merged_counts"))

        # Read back the merged counts before constructing
        # the calendar grid.
        merged_readback = spark.read.parquet(
            str(work / "merged_counts")
        )

        merged_total = (
            merged_readback
            .agg(F.sum("pickup_count").alias("total"))
            .first()["total"]
        )

        print(
            "Combined pickup total across calendar months:",
            merged_total,
            flush=True,
        )

        # Only eligible pickups within the project period
        # should have entered count_zone_hours().
        outside_period_count = (
            merged_readback
            .filter(
                F.col("pickup_hour").isNull()
                | (
                    F.col("pickup_hour")
                    < F.to_timestamp_ntz(
                        F.lit("2023-01-01 00:00:00")
                    )
                )
                | (
                    F.col("pickup_hour")
                    >= F.to_timestamp_ntz(
                        F.lit("2026-01-01 00:00:00")
                    )
                )
            )
            .limit(1)
            .count()
        )

        if outside_period_count != 0:
            raise AssertionError(
                "Merged demand contains out-of-period pickups."
            )

        if not args.sample:
            if merged_total != EXPECTED_FULL_PICKUPS:
                raise AssertionError(
                    f"Merged pickups={merged_total}, "
                    f"expected={EXPECTED_FULL_PICKUPS}"
                )

        # ----------------------------------------------
        # STAGE C: Create zero-filled calendar hours
        # ----------------------------------------------
        for index, (year, month) in enumerate(periods, 1):
            print(
                f"[CALENDAR {index}/{len(periods)}] "
                f"{year}-{month:02d}",
                flush=True,
            )

            month_path = (
                work / "merged_counts"
                / f"pickup_year={year}"
                / f"pickup_month={month}"
            )

            grid = month_hour_grid(
                spark, zones, year, month
            )

            if month_path.is_dir():
                observed = (
                    spark.read.parquet(str(month_path))
                    .select(
                        "PULocationID",
                        "pickup_hour",
                        "pickup_count",
                    )
                )

                dense = fill_zero_hours(grid, observed)
            else:
                dense = grid.withColumn(
                    "pickup_count",
                    F.lit(0).cast("long"),
                )

            dense = (
                dense
                .withColumn(
                    "pickup_year",
                    F.lit(year).cast("int"),
                )
                .withColumn(
                    "pickup_month",
                    F.lit(month).cast("int"),
                )
            )

            dense.write.mode("append").partitionBy(
                "pickup_year",
                "pickup_month",
            ).parquet(str(work / "dense_counts"))

        # ----------------------------------------------
        # STAGE D: Windows across all calendar months
        # ----------------------------------------------
        all_dense = spark.read.parquet(
            str(work / "dense_counts")
        )

        windowed = attach_window_features(all_dense)

        windowed.write.mode("errorifexists").partitionBy(
            "pickup_year",
            "pickup_month",
        ).parquet(str(demand_out))

        # ----------------------------------------------
        # STAGE E: Independent persisted-data validation
        # ----------------------------------------------
        trip_readback = spark.read.parquet(
            str(trips_out)
        )
        demand_readback = spark.read.parquet(
            str(demand_out)
        )

        source_counts = validate_source_months(
            trip_readback
        )

        trip_stats = trip_readback.agg(
            F.count("*").alias("trips"),
            F.sum(
                F.col("is_demand_eligible").cast("long")
            ).alias("demand_eligible"),
            F.sum(
                F.col("is_travel_eligible").cast("long")
            ).alias("travel_eligible"),
            F.sum(
                F.when(
                    F.col("is_demand_eligible")
                    & F.col("pickup_zone").isNull(),
                    1,
                ).otherwise(0)
            ).alias("missing_pickup_zone"),
            F.sum(
                F.when(
                    F.col("is_travel_eligible")
                    & F.col("dropoff_zone").isNull(),
                    1,
                ).otherwise(0)
            ).alias("missing_dropoff_zone"),
        ).first()

        demand_stats = demand_readback.agg(
            F.count("*").alias("zone_hours"),
            F.sum("pickup_count").alias("pickups"),
            F.sum(
                F.when(
                    F.col("pickup_count") == 0,
                    1,
                ).otherwise(0)
            ).alias("zero_hours"),
        ).first()

        if args.sample:
            if merged_total != trip_stats.demand_eligible:
                raise AssertionError(
                    "Sample source-month eligible pickups "
                    "do not equal merged pickup counts."
                )

        start = datetime(
            periods[0][0], periods[0][1], 1
        )
        final_year, final_month = periods[-1]
        after_final = datetime(
            final_year + (final_month == 12),
            final_month % 12 + 1,
            1,
        )

        expected_grid = (
            (after_final - start).days
            * 24
            * zone_count
        )

        if demand_stats.zone_hours != expected_grid:
            raise AssertionError(
                f"Grid rows={demand_stats.zone_hours}; "
                f"expected={expected_grid}"
            )

        if (
            trip_stats.missing_pickup_zone != 0
            or trip_stats.missing_dropoff_zone != 0
        ):
            raise AssertionError(
                "Eligible trips have missing geography."
            )

        if len(source_counts) != len(periods):
            raise AssertionError(
                "Incorrect number of source months."
            )

        if not args.sample:
            assert trip_stats.trips == EXPECTED_FULL_TRIPS
            assert (
                trip_stats.demand_eligible
                == EXPECTED_FULL_PICKUPS
            )
            assert (
                trip_stats.travel_eligible
                == EXPECTED_FULL_TRAVEL
            )
            assert (
                demand_stats.pickups
                == EXPECTED_FULL_PICKUPS
            )

        report = (
            ROOT / "outputs" / "tables" / "phase3_summary_sample.csv"
            if args.sample
            else ROOT / "docs" / "phase3_summary.csv"
        )

        report.parent.mkdir(parents=True, exist_ok=True)

        with report.open(
            "w", newline="", encoding="utf-8"
        ) as file:
            writer = csv.writer(file)
            writer.writerow([
                "mode",
                "source_months",
                "lookup_zones",
                "trip_rows",
                "demand_eligible",
                "travel_eligible",
                "zone_hour_rows",
                "hourly_pickup_total",
                "zero_hours",
            ])
            writer.writerow([
                "sample" if args.sample else "full",
                len(periods),
                zone_count,
                trip_stats.trips,
                trip_stats.demand_eligible,
                trip_stats.travel_eligible,
                demand_stats.zone_hours,
                demand_stats.pickups,
                demand_stats.zero_hours,
            ])

        print("=" * 64)
        print("PHASE 3 BUILD AND READBACK PASSED")
        print("=" * 64)
        print("Trips:", trip_stats.trips)
        print("Eligible pickups:", trip_stats.demand_eligible)
        print("Eligible travel:", trip_stats.travel_eligible)
        print("Zone-hour rows:", demand_stats.zone_hours)
        print("Hourly pickups:", demand_stats.pickups)
        print("Zero-count hours:", demand_stats.zero_hours)
        print("Report:", report)

        if args.sample:
            print(
                "NOTE: This is one SOURCE-month sample. "
                "Its calendar-month output is not a "
                "complete January citywide audit."
            )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()