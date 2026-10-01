import argparse
import csv
import json
import re
import shutil
import sys
from functools import reduce
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = ROOT / "src"

if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))


from nyc_taxi.validation import (  # noqa: E402
    CANONICAL_SOURCE_COLUMNS,
    QUALITY_FLAG_COLUMNS,
    add_quality_flags,
    canonicalize_trip_schema,
    drop_exact_duplicates,
)


RAW_DIR = ROOT / "data" / "raw" / "yellow"

ZONE_LOOKUP = (
    ROOT
    / "data"
    / "reference"
    / "taxi_zone_lookup.csv"
)

MANIFEST_PATH = (
    ROOT
    / "docs"
    / "data_manifest.csv"
)

FULL_CURATED_PATH = (
    ROOT
    / "data"
    / "curated"
    / "trips"
)

SAMPLE_CURATED_PATH = (
    ROOT
    / "data"
    / "curated"
    / "sample_trips"
)

FULL_PROFILE_PATH = (
    ROOT
    / "docs"
    / "phase2_quality_profile.csv"
)

SAMPLE_PROFILE_PATH = (
    ROOT
    / "docs"
    / "phase2_quality_profile_sample.csv"
)

FULL_COUNTS_PATH = (
    ROOT
    / "docs"
    / "phase2_monthly_counts.csv"
)

SAMPLE_COUNTS_PATH = (
    ROOT
    / "docs"
    / "phase2_monthly_counts_sample.csv"
)


FILE_PATTERN = re.compile(
    r"yellow_tripdata_(\d{4})-(\d{2})\.parquet"
)


# One representative file from each of the three
# raw schema variants found during Phase 1.
SAMPLE_FILE_NAMES = {
    "yellow_tripdata_2023-01.parquet",
    "yellow_tripdata_2023-02.parquet",
    "yellow_tripdata_2025-01.parquet",
}


def parse_args():
    parser = argparse.ArgumentParser(
        description=(
            "Build the Phase 2 curated NYC "
            "Yellow Taxi dataset."
        )
    )

    parser.add_argument(
        "--sample",
        action="store_true",
        help=(
            "Run against one representative file "
            "from each Phase 1 schema variant."
        ),
    )

    return parser.parse_args()


def load_manifest():
    with MANIFEST_PATH.open(
        "r",
        encoding="utf-8",
        newline="",
    ) as file:
        return list(csv.DictReader(file))


def selected_paths(sample_mode: bool):
    paths = sorted(
        RAW_DIR.glob("*/*.parquet")
    )

    if sample_mode:
        paths = [
            path
            for path in paths
            if path.name in SAMPLE_FILE_NAMES
        ]

        if len(paths) != 3:
            raise RuntimeError(
                "Sample mode expected exactly "
                "3 representative files, "
                f"found {len(paths)}."
            )
    else:
        if len(paths) != 36:
            raise RuntimeError(
                "Full Phase 2 run expected "
                "36 monthly files, "
                f"found {len(paths)}."
            )

    return paths


def expected_manifest_counts(paths):
    manifest = load_manifest()

    selected_names = {
        path.name
        for path in paths
    }

    selected = [
        row
        for row in manifest
        if row["file_name"] in selected_names
    ]

    if len(selected) != len(paths):
        raise RuntimeError(
            "Manifest/file mismatch."
        )

    monthly_counts = {}

    for row in selected:
        key = (
            int(row["year"]),
            int(row["month"]),
        )

        monthly_counts[key] = int(
            row["row_count"]
        )

    return monthly_counts


def build_standardized_dataframe(
    spark: SparkSession,
    paths,
) -> DataFrame:
    dataframes = []

    for index, path in enumerate(
        paths,
        start=1,
    ):
        match = FILE_PATTERN.fullmatch(
            path.name
        )

        if match is None:
            raise RuntimeError(
                f"Unexpected filename: {path.name}"
            )

        year = int(match.group(1))
        month = int(match.group(2))

        print(
            f"[{index:02d}/{len(paths):02d}] "
            f"Standardizing {path.name}"
        )

        raw_df = spark.read.parquet(
            str(path)
        )

        canonical_df = (
            canonicalize_trip_schema(
                raw_df,
                source_year=year,
                source_month=month,
                source_file=path.name,
            )
        )

        dataframes.append(canonical_df)

    return reduce(
        lambda left, right: left.unionByName(
            right
        ),
        dataframes,
    )


def load_valid_location_ids(
    spark: SparkSession,
):
    zone_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(str(ZONE_LOOKUP))
    )

    location_rows = (
        zone_df
        .select("LocationID")
        .where(
            F.col("LocationID").isNotNull()
        )
        .distinct()
        .collect()
    )

    location_ids = sorted(
        int(row["LocationID"])
        for row in location_rows
    )

    if not location_ids:
        raise RuntimeError(
            "No Taxi Zone LocationIDs found."
        )

    return location_ids


def collect_quality_profile(
    df: DataFrame,
):
    expressions = [
        F.count("*").alias("row_count")
    ]

    for column_name in CANONICAL_SOURCE_COLUMNS:
        expressions.append(
            F.sum(
                F.when(
                    F.col(column_name).isNull(),
                    1,
                ).otherwise(0)
            )
            .cast("long")
            .alias(
                f"null__{column_name}"
            )
        )

    for flag_name in QUALITY_FLAG_COLUMNS:
        expressions.append(
            F.sum(
                F.col(flag_name).cast("long")
            ).alias(flag_name)
        )

    expressions.extend(
        [
            F.sum(
                F.col(
                    "quality_any_issue"
                ).cast("long")
            ).alias("quality_any_issue"),

            F.sum(
                F.col(
                    "is_demand_eligible"
                ).cast("long")
            ).alias("is_demand_eligible"),

            F.sum(
                F.col(
                    "is_travel_eligible"
                ).cast("long")
            ).alias("is_travel_eligible"),

            F.min(
                "qc_trip_duration_seconds"
            ).alias(
                "duration_seconds_min_all"
            ),

            F.max(
                "qc_trip_duration_seconds"
            ).alias(
                "duration_seconds_max_all"
            ),

            F.percentile_approx(
                F.when(
                    F.col(
                        "qc_trip_duration_seconds"
                    ) > 0,
                    F.col(
                        "qc_trip_duration_seconds"
                    ),
                ),
                [0.50, 0.95, 0.99, 0.999],
                10000,
            ).alias(
                "positive_duration_seconds_percentiles"
            ),

            F.min("trip_distance").alias(
                "trip_distance_min_all"
            ),

            F.max("trip_distance").alias(
                "trip_distance_max_all"
            ),

            F.percentile_approx(
                F.when(
                    F.col("trip_distance") > 0,
                    F.col("trip_distance"),
                ),
                [0.50, 0.95, 0.99, 0.999],
                10000,
            ).alias(
                "positive_trip_distance_percentiles"
            ),
        ]
    )

    return (
        df
        .agg(*expressions)
        .first()
        .asDict(recursive=True)
    )


def normalize_csv_value(value):
    if value is None:
        return ""

    if isinstance(value, (list, dict)):
        return json.dumps(value)

    return value


def write_quality_profile(
    path: Path,
    before_profile,
    after_profile,
):
    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    metrics = sorted(
        set(before_profile)
        | set(after_profile)
    )

    with path.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "metric",
                "before_dedup",
                "after_dedup",
            ],
            lineterminator="\n",
        )

        writer.writeheader()

        for metric in metrics:
            writer.writerow(
                {
                    "metric": metric,
                    "before_dedup":
                        normalize_csv_value(
                            before_profile.get(
                                metric
                            )
                        ),
                    "after_dedup":
                        normalize_csv_value(
                            after_profile.get(
                                metric
                            )
                        ),
                }
            )


def write_monthly_counts(
    path: Path,
    before_counts,
    after_counts,
):
    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    all_keys = sorted(
        set(before_counts)
        | set(after_counts)
    )

    with path.open(
        "w",
        encoding="utf-8",
        newline="",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=[
                "year",
                "month",
                "before_rows",
                "after_rows",
                "exact_duplicates_removed",
            ],
            lineterminator="\n",
        )

        writer.writeheader()

        for year, month in all_keys:
            before = before_counts.get(
                (year, month),
                0,
            )

            after = after_counts.get(
                (year, month),
                0,
            )

            writer.writerow(
                {
                    "year": year,
                    "month": f"{month:02d}",
                    "before_rows": before,
                    "after_rows": after,
                    "exact_duplicates_removed":
                        before - after,
                }
            )


def main():
    args = parse_args()

    sample_mode = args.sample

    paths = selected_paths(
        sample_mode
    )

    expected_monthly_counts = (
        expected_manifest_counts(paths)
    )

    expected_total_rows = sum(
        expected_monthly_counts.values()
    )

    if sample_mode:
        curated_path = SAMPLE_CURATED_PATH
        profile_path = SAMPLE_PROFILE_PATH
        counts_path = SAMPLE_COUNTS_PATH
        run_name = "SAMPLE"
    else:
        curated_path = FULL_CURATED_PATH
        profile_path = FULL_PROFILE_PATH
        counts_path = FULL_COUNTS_PATH
        run_name = "FULL"

    spark = (
        SparkSession.builder
        .appName(
            f"COMP644-Phase2-{run_name}"
        )
        .master("local[4]")
        .config(
            "spark.sql.adaptive.enabled",
            "true",
        )
        .config(
            "spark.sql.adaptive.coalescePartitions.enabled",
            "false",
        )
        .config(
            "spark.sql.shuffle.partitions",
            "64",
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("=" * 72)
    print(
        f"COMP 644 - Phase 2 "
        f"Cleaning & Validation ({run_name})"
    )
    print("=" * 72)
    print(
        f"Files selected: {len(paths)}"
    )
    print(
        "Expected rows from Phase 1 manifest: "
        f"{expected_total_rows}"
    )

    valid_location_ids = (
        load_valid_location_ids(spark)
    )

    print(
        "Valid Taxi Zone IDs loaded: "
        f"{len(valid_location_ids)}"
    )

    standardized = (
        build_standardized_dataframe(
            spark,
            paths,
        )
    )

    flagged = add_quality_flags(
        standardized,
        valid_location_ids,
    )

    print()
    print(
        "Collecting pre-deduplication "
        "quality profile..."
    )

    before_profile = (
        collect_quality_profile(flagged)
    )

    observed_before = int(
        before_profile["row_count"]
    )

    if observed_before != expected_total_rows:
        raise RuntimeError(
            "Phase 2 input count does not "
            "match Phase 1 manifest. "
            f"Expected {expected_total_rows}, "
            f"observed {observed_before}."
        )

    print(
        "Input count matches Phase 1 manifest."
    )

    # The duplicate key includes source_file, so exact
    # deduplication can be performed independently for
    # each monthly source file. This avoids one very large
    # shuffle across the complete multi-year dataset.

    if curated_path.exists():
        shutil.rmtree(curated_path)

    print()
    print(
        "Writing curated Parquet month-by-month to: "
        f"{curated_path}"
    )

    # The global pre-deduplication profile has already
    # been materialized above. These query-plan references
    # are no longer needed for the monthly write stage.
    del flagged
    del standardized

    for index, path in enumerate(
        paths,
        start=1,
    ):
        match = FILE_PATTERN.fullmatch(
            path.name
        )

        if match is None:
            raise RuntimeError(
                f"Unexpected filename: {path.name}"
            )

        year = int(match.group(1))
        month = int(match.group(2))

        print(
            f"[{index:02d}/{len(paths):02d}] "
            f"Cleaning and writing "
            f"{year}-{month:02d}: {path.name}"
        )

        raw_month = spark.read.parquet(
            str(path)
        )

        canonical_month = (
            canonicalize_trip_schema(
                raw_month,
                source_year=year,
                source_month=month,
                source_file=path.name,
            )
        )

        flagged_month = add_quality_flags(
            canonical_month,
            valid_location_ids,
        )

        curated_month = drop_exact_duplicates(
            flagged_month
        )

        (
            curated_month.write
            .mode("append")
            .partitionBy(
                "source_year",
                "source_month",
            )
            .parquet(str(curated_path))
        )

    print(
        "Curated Parquet write complete."
    )

    # Read the actual written artifact back.
    verified_curated = (
        spark.read.parquet(
            str(curated_path)
        )
    )

    print()
    print(
        "Collecting post-deduplication "
        "quality profile..."
    )

    after_profile = (
        collect_quality_profile(
            verified_curated
        )
    )

    after_month_rows = (
        verified_curated
        .groupBy(
            "source_year",
            "source_month",
        )
        .count()
        .collect()
    )

    after_monthly_counts = {
        (
            int(row["source_year"]),
            int(row["source_month"]),
        ): int(row["count"])
        for row in after_month_rows
    }

    expected_partition_count = len(
        expected_monthly_counts
    )

    observed_partition_count = len(
        after_monthly_counts
    )

    if (
        observed_partition_count
        != expected_partition_count
    ):
        raise RuntimeError(
            "Unexpected number of curated "
            "year/month partitions. "
            f"Expected "
            f"{expected_partition_count}, "
            f"observed "
            f"{observed_partition_count}."
        )

    before_rows = int(
        before_profile["row_count"]
    )

    after_rows = int(
        after_profile["row_count"]
    )

    duplicates_removed = (
        before_rows - after_rows
    )

    if after_rows > before_rows:
        raise RuntimeError(
            "Curated row count cannot exceed "
            "pre-deduplication input count."
        )

    write_quality_profile(
        profile_path,
        before_profile,
        after_profile,
    )

    write_monthly_counts(
        counts_path,
        expected_monthly_counts,
        after_monthly_counts,
    )

    print()
    print("=" * 72)
    print(
        f"PHASE 2 {run_name} RUN COMPLETE"
    )
    print("=" * 72)
    print(
        f"Rows before exact dedup: "
        f"{before_rows}"
    )
    print(
        f"Rows after exact dedup: "
        f"{after_rows}"
    )
    print(
        f"Exact duplicates removed: "
        f"{duplicates_removed}"
    )
    print(
        "Demand-eligible rows: "
        f"{after_profile['is_demand_eligible']}"
    )
    print(
        "Travel-eligible rows: "
        f"{after_profile['is_travel_eligible']}"
    )
    print(
        f"Partitions verified: "
        f"{observed_partition_count}"
    )
    print(
        f"Curated path: {curated_path}"
    )
    print(
        f"Quality profile: {profile_path}"
    )
    print(
        f"Monthly counts: {counts_path}"
    )

    print()
    print("Curated schema:")
    verified_curated.printSchema()

    spark.stop()


if __name__ == "__main__":
    main()