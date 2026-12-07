# Phase 2 Cleaning and Validation Decisions

## Purpose

Phase 2 converts the raw NYC TLC Yellow Taxi trip records into a consistent and validated curated dataset while preserving the original raw files unchanged.

The curated layer is intended to provide a reproducible input for later feature engineering, Taxi Zone enrichment, Spark aggregations, exploratory data analysis, travel-time analysis, clustering, and demand prediction.

The Phase 2 strategy separates:

- schema standardization,
- data-quality identification,
- exact duplicate removal,
- task-specific eligibility,

rather than aggressively deleting every record containing a potential quality issue.

## Raw Data Preservation

The original NYC TLC monthly Parquet files are preserved unchanged under:

```text
data/raw/yellow/
```

No Phase 2 transformation modifies the original raw files in place.

Phase 2 writes a separate curated dataset under:

```text
data/curated/trips/
```

This separation preserves source-data reproducibility.

## Canonical Schema

Phase 1 identified three raw schema variants:

1. January 2023
2. February 2023 through December 2024
3. January 2025 through December 2025

Phase 2 standardizes those raw variants into one canonical schema before downstream use.

### Canonical Type Standardization

The principal canonical types include:

- `VendorID`: long
- `tpep_pickup_datetime`: timestamp without timezone
- `tpep_dropoff_datetime`: timestamp without timezone
- `passenger_count`: double
- `trip_distance`: double
- `RatecodeID`: double
- `store_and_fwd_flag`: string
- `PULocationID`: long
- `DOLocationID`: long
- `payment_type`: long
- fare, surcharge, tax, tip, toll, airport-fee, and related monetary fields: double
- `cbd_congestion_fee`: double

`passenger_count` and `RatecodeID` remain `double` in the canonical schema because the raw schema audit observed both integer and double representations. This avoids silently truncating source values during schema harmonization.

## Airport Fee Standardization

January 2023 uses the raw field name:

```text
airport_fee
```

while later raw files use:

```text
Airport_fee
```

Phase 2 standardizes both representations to the canonical field:

```text
airport_fee
```

## 2025 CBD Congestion Fee

The 2025 raw schema contains:

```text
cbd_congestion_fee
```

The canonical schema includes this nullable field for all project years.

For 2023 and 2024 records, the field is NULL because it was not present in those source schemas.

After exact deduplication, the curated dataset contains:

```text
79,479,940
```

NULL `cbd_congestion_fee` values. This equals the complete curated 2023-2024 record count and is therefore structural missingness introduced by schema harmonization rather than evidence that those earlier records failed to report an existing field.

The field represents a monetary congestion-pricing charge. It is not treated as a direct measurement of road congestion.

## Provenance Fields

Phase 2 records source provenance using:

```text
source_year
source_month
source_file
```

These fields identify the monthly TLC source file from which each curated record originated.

## Duration Validation

Phase 2 calculates a validation duration:

```text
drop-off timestamp - pickup timestamp
```

in seconds and stores it as:

```text
qc_trip_duration_seconds
```

Records whose calculated duration is zero or negative are flagged using:

```text
quality_nonpositive_duration
```

The final curated dataset contains:

```text
575,383
```

records with nonpositive duration.

Phase 2 does not impose an arbitrary maximum positive-duration threshold.

The maximum observed positive durations include extreme values. Subsequent exploratory analysis investigated these observations through diagnostic thresholds and sensitivity scenarios. No additional upper-duration exclusion rule was adopted.

## Distance Validation

Trip distance is evaluated using three separate conditions:

```text
quality_missing_trip_distance
quality_negative_trip_distance
quality_zero_trip_distance
```

In the final curated dataset:

- missing trip distance: 0
- negative trip distance: 0
- zero trip distance: 2,952,717

A zero-distance record is not automatically removed because it may still represent a valid observed pickup for demand analysis even though it is not suitable for travel-time or speed analysis.

Phase 2 does not impose an arbitrary maximum positive-distance threshold.

Positive extreme distances were investigated during exploratory data analysis. Additional distance restrictions were evaluated as sensitivity scenarios but were not adopted as new cleaning rules.

## Timestamp and Source-Month Validation

Phase 2 validates:

```text
quality_missing_pickup_datetime
quality_missing_dropoff_datetime
quality_pickup_outside_project_period
quality_pickup_month_mismatch
```

Final curated counts are:

- missing pickup timestamp: 0
- missing drop-off timestamp: 0
- pickup outside the 2023-2025 project period: 147
- pickup/source-month mismatch: 1,364

A source-month mismatch is retained and flagged rather than automatically removed.

The source year/month fields describe the raw TLC file in which the record appeared. Analytical time features are derived from the actual pickup timestamp.

## Location Validation

Pickup and drop-off LocationIDs are checked against the TLC Taxi Zone lookup.

Phase 2 uses the reference table only to determine whether each LocationID is recognized.

The final curated dataset contains:

- invalid pickup LocationIDs: 0
- invalid drop-off LocationIDs: 0

Human-readable Taxi Zone, borough, and service-zone enrichment is performed separately during analytical feature engineering, preserving the distinction between data validation and analytical transformation.

## Demand Eligibility

A record is demand-eligible when:

1. the pickup timestamp is present,
2. the pickup timestamp falls within the project period from January 1, 2023 through December 31, 2025, and
3. the pickup LocationID exists in the TLC Taxi Zone reference data.

The resulting flag is:

```text
is_demand_eligible
```

After exact deduplication:

```text
128,202,394
```

of:

```text
128,202,541
```

curated records are demand-eligible.

The 147 demand-ineligible records correspond to pickups outside the project period because the final dataset contains no missing pickup timestamps and no invalid pickup LocationIDs.

A pickup/source-month mismatch by itself does not make a record demand-ineligible.

## Travel-Time Eligibility

A record is travel-time eligible when:

1. it is demand-eligible,
2. the drop-off timestamp is present,
3. calculated trip duration is positive,
4. trip distance is present and positive, and
5. the drop-off LocationID exists in the TLC Taxi Zone reference data.

The resulting flag is:

```text
is_travel_eligible
```

After exact deduplication:

```text
124,713,271
```

records are travel-time eligible.

A record can therefore remain useful for observed-demand analysis even when it is unsuitable for travel-time analysis.

## Quality-Issue Tracking

Phase 2 maintains individual quality flags and also calculates:

```text
quality_issue_count
quality_any_issue
```

After exact deduplication:

```text
3,490,395
```

records contain at least one tracked Phase 2 quality issue.

Quality flags can overlap. Their individual counts should therefore not be summed and interpreted as the number of distinct problematic rows.

## Missing-Value Handling

Phase 2 does not automatically impute missing timestamps, distances, location identifiers, passenger counts, fare fields, or other source values.

Missingness is preserved and documented unless a later analytical stage has a specific justified treatment.

Several raw fields contain substantial source missingness. For example, the final quality profile contains 17,012,482 NULL values in fields including:

```text
passenger_count
RatecodeID
store_and_fwd_flag
airport_fee
congestion_surcharge
```

These values are retained rather than filled with invented values.

The pre-2025 NULL values for `cbd_congestion_fee` are treated separately as structural schema-related nulls.

## Filtering Policy

Phase 2 does not physically discard all records containing a quality flag.

Instead, the curated dataset preserves standardized records and attaches explicit validation metadata.

This is intentional because different downstream tasks have different validity requirements.

For example:

- a record with zero trip distance may still contribute a valid pickup to observed-demand analysis,
- the same record is not suitable for travel-time analysis.

Downstream analyses will therefore use:

```text
is_demand_eligible
```

or:

```text
is_travel_eligible
```

as appropriate.

The only Phase 2 row-removal operation is exact duplicate removal.

## Duplicate Handling

The published Yellow Taxi records used by this project do not provide a simple globally unique trip identifier.

Phase 2 therefore avoids fuzzy or heuristic deduplication based on combinations such as pickup time and zone, because legitimate trips may share those values.

An exact duplicate is defined using the complete canonical source fields together with:

```text
source_file
```

Exact duplicates are removed only when all duplicate-key values match.

The full Phase 2 build found and removed:

```text
7
```

exact duplicate records.

They occurred in the following source months:

| Source month | Exact duplicates removed |
|---|---:|
| 2023-11 | 2 |
| 2024-02 | 1 |
| 2024-07 | 1 |
| 2024-10 | 2 |
| 2025-07 | 1 |
| **Total** | **7** |

No exact duplicates were removed from the other 31 monthly files.

## Processing Strategy

Exact duplicate removal is performed independently within each monthly source file.

This preserves the project's duplicate definition because `source_file` is part of the duplicate key. Records from different monthly source files therefore cannot qualify as exact duplicates under the defined rule.

The initial implementation attempted a larger combined deduplication operation and encountered local Spark memory pressure.

The pipeline was redesigned to clean, deduplicate, and write each monthly source file independently.

This reduces peak shuffle size and memory pressure in the local Spark development environment while preserving the defined deduplication semantics.

Global pre-deduplication and post-deduplication quality profiles are still produced across the complete selected dataset.

## Curated Storage

The final curated dataset is stored under:

```text
data/curated/trips/
```

using Parquet.

The output is partitioned by:

```text
source_year
source_month
```

These are provenance-oriented partitions describing the source TLC file.

All 36 expected year/month partitions were verified after the full build.

## Actual Phase 2 Results

The complete 2023-2025 Phase 2 run produced the following verified results:

| Metric | Verified value |
|---|---:|
| Raw/input rows before exact deduplication | 128,202,548 |
| Curated rows after exact deduplication | 128,202,541 |
| Exact duplicate rows removed | 7 |
| Demand-eligible rows | 128,202,394 |
| Travel-time-eligible rows | 124,713,271 |
| Rows containing at least one tracked quality issue | 3,490,395 |
| Year/month partitions verified | 36 |

Detailed reproducible evidence is stored in:

```text
docs/phase2_quality_profile.csv
docs/phase2_monthly_counts.csv
```

An independent Spark read-back of:

```text
data/curated/trips/
```

confirmed:

```text
128,202,541 total curated rows
128,202,394 demand-eligible rows
124,713,271 travel-time-eligible rows
3,490,395 rows with at least one tracked quality issue
```

The independent year/month counts also matched the generated Phase 2 monthly-count report.

## Distribution Summary for Later EDA

Phase 2 records approximate positive-value percentiles for diagnostic purposes.

After exact deduplication, positive trip-duration percentiles at approximately the 50th, 95th, 99th, and 99.9th percentiles are:

```text
[788, 2618, 4201, 7094] seconds
```

Positive trip-distance percentiles at the same probability levels are:

```text
[1.84, 14.27, 20.01, 30.01] miles
```

These percentile values are descriptive diagnostics.

They are not used as automatic exclusion thresholds.

Because the implementation uses Spark `percentile_approx`, very small differences between separately evaluated approximate percentile summaries are not interpreted as row-count discrepancies.

## Outlier Policy

Phase 2 marks logically invalid conditions such as nonpositive trip duration but intentionally does not define arbitrary maximum positive duration or distance thresholds.

Extreme positive values remain in the curated dataset for empirical investigation during Phase 4 EDA.

Any later exclusion or winsorization rule must be justified using:

- observed distributions,
- domain interpretation,
- the project research question,
- downstream analytical effects,
- documented reasoning.

No later stage should silently remove extreme observations without recording the decision.

## Phase 2 Validation Status

Phase 2 validation currently includes:

- canonicalization of all three observed raw schema variants,
- airport-fee name harmonization,
- nullable handling of the 2025-only CBD congestion-fee field,
- timestamp validation,
- project-period validation,
- source-month validation,
- trip-duration validation,
- trip-distance validation,
- Taxi Zone ID validation,
- explicit quality flags,
- demand eligibility,
- travel-time eligibility,
- exact duplicate handling,
- full input-count verification against the Phase 1 manifest,
- partitioned curated Parquet generation,
- independent curated-data read-back,
- 36-partition verification,
- five passing automated validation tests.

Phase 3 subsequently used this validated curated layer to generate the complete trip-feature and zone-hour analytical datasets. Its full build and independent validation passed on October 13, 2026.