# NYC Yellow Taxi Project Data Dictionary

## Source

Primary source: NYC Taxi & Limousine Commission (TLC)

Dataset: Yellow Taxi Trip Records

Project period: 2023-2025

Raw format: Monthly Parquet files

Supporting reference data:

- NYC TLC Taxi Zone Lookup Table
- NYC TLC Taxi Zone geographic shapefile

## Raw Data Grain

One raw row represents one recorded Yellow Taxi trip.

The dataset contains recorded completed trips and therefore measures observed or realized Yellow Taxi pickup activity rather than total latent transportation demand.

## Phase 1 Schema Audit Summary

The raw data is not represented by one identical schema across every monthly file.

Three raw schema variants were observed:

1. January 2023
2. February 2023 through December 2024
3. January 2025 through December 2025

Important raw-schema differences include:

- January 2023 stores several identifier/count fields using different numeric Spark types than later files.
- January 2023 uses `airport_fee`, while later files use `Airport_fee`.
- 2025 files contain an additional `cbd_congestion_fee` field.

The raw files remain unchanged.

Phase 2 standardized these differences into a canonical curated schema.

## Raw Variables

| Field | TLC Meaning / Interpretation | Project Use | Actual Raw Spark Type(s) | Notes |
|---|---|---|---|---|
| `VendorID` | Code identifying the technology provider associated with the trip record | Data-quality/provenance context; not a primary modeling variable | `int`, `bigint` | January 2023 differs from later files |
| `tpep_pickup_datetime` | Date/time when the taximeter was engaged | Pickup time; temporal analysis; demand aggregation | `timestamp_ntz` | Core project field |
| `tpep_dropoff_datetime` | Date/time when the taximeter was disengaged | Used to derive trip duration | `timestamp_ntz` | Core project field |
| `passenger_count` | Number of passengers recorded for the trip | Descriptive and data-quality analysis | `bigint`, `double` | January 2023 differs from later files |
| `trip_distance` | Trip distance in miles reported by the taximeter | Travel-time analysis and later derived average trip speed | `double` | Validated during Phase 2 |
| `RatecodeID` | Code identifying the final rate category applied to the trip | Descriptive/data-quality context | `bigint`, `double` | January 2023 differs from later files |
| `store_and_fwd_flag` | Indicates whether the trip record was temporarily stored before transmission | Data-quality/descriptive context | `string` | Not central to the research question |
| `PULocationID` | TLC Taxi Zone identifier where the meter was engaged | Pickup geography and observed demand location | `int`, `bigint` | Categorical identifier |
| `DOLocationID` | TLC Taxi Zone identifier where the meter was disengaged | Drop-off geography | `int`, `bigint` | Categorical identifier |
| `payment_type` | Code representing recorded payment method | Descriptive analysis if needed | `bigint` | Not a primary demand predictor |
| `fare_amount` | Meter-calculated time-and-distance fare | Available source variable | `double` | Not planned as a forward-looking demand predictor |
| `extra` | Additional miscellaneous charges/surcharges | Source-data documentation | `double` | Not central to core analysis |
| `mta_tax` | MTA-related tax | Source-data documentation | `double` | Not central to core analysis |
| `tip_amount` | Recorded tip amount | Source-data documentation | `double` | Cash tips may not be fully represented |
| `tolls_amount` | Total toll amount | Source-data documentation | `double` | Not central to core analysis |
| `improvement_surcharge` | Improvement surcharge | Source-data documentation | `double` | Not central to core analysis |
| `total_amount` | Total recorded amount charged | Source-data documentation | `double` | Not planned as a demand-model predictor |
| `congestion_surcharge` | Congestion-related surcharge amount | Source-data documentation | `double` | Monetary charge, not direct traffic congestion |
| `airport_fee` / `Airport_fee` | Airport-related fee | Schema harmonization/source documentation | `double` | January 2023 uses `airport_fee`; later schemas use `Airport_fee` |
| `cbd_congestion_fee` | 2025 Congestion Relief Zone-related per-trip charge | 2025 schema/policy context | `double` | Present only in 2025 raw files; not a direct congestion measurement |

## Taxi Zone Lookup Variables

| Field | Meaning | Actual Spark Type | Project Use |
|---|---|---|---|
| `LocationID` | TLC Taxi Zone identifier | `int` | Validation key and later pickup/drop-off enrichment key |
| `Borough` | Borough associated with the Taxi Zone | `string` | Borough-level geographic analysis |
| `Zone` | Taxi Zone name | `string` | Human-readable geographic analysis |
| `service_zone` | TLC service-zone category | `string` | Supporting geographic context |

## Phase 2 Curated Dataset

Phase 2 standardizes the three observed raw schema variants into one canonical curated schema.

Curated path:

```text
data/curated/trips/
```

Storage format:

```text
Parquet
```

Storage partitions:

```text
source_year
source_month
```

Curated grain:

> One row represents one standardized, deduplicated recorded Yellow Taxi trip with provenance and Phase 2 quality metadata.

The final curated dataset contains:

```text
128,202,541 rows
```

after removing seven exact within-source duplicate records from the 128,202,548 raw/input rows.

## Canonical Source Fields

| Field | Canonical Spark Type | Phase 2 interpretation |
|---|---|---|
| `VendorID` | `long` | Standardized vendor/provider code |
| `tpep_pickup_datetime` | `timestamp_ntz` | Pickup timestamp |
| `tpep_dropoff_datetime` | `timestamp_ntz` | Drop-off timestamp |
| `passenger_count` | `double` | Recorded passenger count |
| `trip_distance` | `double` | Meter-reported trip distance in miles |
| `RatecodeID` | `double` | Recorded rate code |
| `store_and_fwd_flag` | `string` | Store-and-forward indicator |
| `PULocationID` | `long` | Pickup TLC Taxi Zone identifier |
| `DOLocationID` | `long` | Drop-off TLC Taxi Zone identifier |
| `payment_type` | `long` | Payment-type code |
| `fare_amount` | `double` | Recorded fare amount |
| `extra` | `double` | Recorded extra charge |
| `mta_tax` | `double` | Recorded MTA tax |
| `tip_amount` | `double` | Recorded tip amount |
| `tolls_amount` | `double` | Recorded toll amount |
| `improvement_surcharge` | `double` | Recorded improvement surcharge |
| `total_amount` | `double` | Recorded total amount |
| `congestion_surcharge` | `double` | Recorded congestion surcharge |
| `airport_fee` | `double` | Canonical airport-fee field |
| `cbd_congestion_fee` | `double` | Nullable canonical CBD congestion-fee field |

## Schema Harmonization

### Airport Fee

January 2023 uses:

```text
airport_fee
```

while later raw schemas use:

```text
Airport_fee
```

Phase 2 standardizes both to:

```text
airport_fee
```

with canonical type:

```text
double
```

### CBD Congestion Fee

The 2025-only raw field:

```text
cbd_congestion_fee
```

is represented as nullable:

```text
double
```

across the complete canonical schema.

For 2023 and 2024 records the value is NULL because the source field did not yet exist.

After exact deduplication, all 79,479,940 curated records from 2023-2024 contain structural NULL values for this field.

The field is a monetary charge and is not interpreted as a direct traffic-congestion measurement.

## Provenance Fields

| Field | Type | Meaning |
|---|---|---|
| `source_year` | `integer` | Year associated with the raw monthly source file |
| `source_month` | `integer` | Month associated with the raw monthly source file |
| `source_file` | `string` | Original TLC Parquet filename |

These are provenance fields.

They do not replace temporal features derived later from the actual pickup timestamp.

## Phase 2 Validation Fields

| Field | Type | Meaning |
|---|---|---|
| `qc_trip_duration_seconds` | `long` | Drop-off timestamp minus pickup timestamp in seconds, used for Phase 2 validation |
| `quality_missing_pickup_datetime` | `boolean` | Pickup timestamp is missing |
| `quality_missing_dropoff_datetime` | `boolean` | Drop-off timestamp is missing |
| `quality_pickup_outside_project_period` | `boolean` | Pickup timestamp lies outside 2023-2025 |
| `quality_pickup_month_mismatch` | `boolean` | Pickup timestamp year/month differs from source-file year/month |
| `quality_nonpositive_duration` | `boolean` | Derived trip duration is zero or negative |
| `quality_missing_trip_distance` | `boolean` | Trip distance is missing |
| `quality_negative_trip_distance` | `boolean` | Trip distance is negative |
| `quality_zero_trip_distance` | `boolean` | Trip distance equals zero |
| `quality_invalid_pickup_location` | `boolean` | Pickup LocationID is absent from the TLC Taxi Zone lookup |
| `quality_invalid_dropoff_location` | `boolean` | Drop-off LocationID is absent from the TLC Taxi Zone lookup |
| `is_demand_eligible` | `boolean` | Record satisfies Phase 2 requirements for observed pickup-demand analysis |
| `is_travel_eligible` | `boolean` | Record satisfies Phase 2 requirements for travel-time analysis |
| `quality_issue_count` | `integer` | Number of tracked Phase 2 quality conditions present on the record |
| `quality_any_issue` | `boolean` | At least one tracked Phase 2 quality condition is present |

## Demand Eligibility Definition

A record is demand-eligible when:

- pickup timestamp is present,
- pickup timestamp is within the 2023-2025 project period,
- pickup LocationID is recognized by the TLC Taxi Zone lookup.

Final verified demand-eligible rows:

```text
128,202,394
```

## Travel-Time Eligibility Definition

A record is travel-time eligible when:

- it is demand-eligible,
- drop-off timestamp is present,
- trip duration is positive,
- trip distance is present and positive,
- drop-off LocationID is recognized by the TLC Taxi Zone lookup.

Final verified travel-time-eligible rows:

```text
124,713,271
```

## Duplicate Definition

The project does not have a simple published unique trip identifier for these records.

Phase 2 therefore performs only exact duplicate removal.

The duplicate key consists of the canonical source fields together with:

```text
source_file
```

This ensures that duplicate removal occurs within source provenance rather than heuristically combining potentially legitimate trips.

Final verified exact duplicates removed:

```text
7
```

## Phase 2 Quality Summary

| Metric | Curated count |
|---|---:|
| Total curated rows | 128,202,541 |
| Demand-eligible rows | 128,202,394 |
| Travel-time-eligible rows | 124,713,271 |
| Rows with at least one tracked quality issue | 3,490,395 |
| Missing pickup timestamp | 0 |
| Missing drop-off timestamp | 0 |
| Pickup outside project period | 147 |
| Pickup/source-month mismatch | 1,364 |
| Nonpositive duration | 575,383 |
| Missing trip distance | 0 |
| Negative trip distance | 0 |
| Zero trip distance | 2,952,717 |
| Invalid pickup LocationID | 0 |
| Invalid drop-off LocationID | 0 |

Detailed cleaning logic and reproducible before/after evidence are documented in:

```text
docs/cleaning_decisions.md
docs/phase2_quality_profile.csv
docs/phase2_monthly_counts.csv
```

## Phase 2 to Phase 3 Data Contract

Phase 2 validates source records, standardizes
schemas, and assigns demand/travel eligibility.

Phase 3 uses the validated curated records to
create analytical features, enrich pickup and
drop-off geography using broadcast joins, and
aggregate observed pickups by zone and hour.

The two datasets have different grains:

- `trip_features`: one curated trip per row
- `zone_hour_demand`: one pickup zone per nominal hour

Phase 3 was built and independently validated
on October 13, 2026.

The source-provenance fields `source_year`
and `source_month` must not be confused with
actual pickup-calendar fields `pickup_year`
and `pickup_month`.

## Phase 3 Analytical Features

| Field | Spark type | Meaning | Notes |
|---|---|---|---|
| pickup_hour | timestamp_ntz | Pickup timestamp truncated to nominal hour | Used as hourly demand key |
| pickup_date | date | Calendar date of pickup | Derived from actual pickup |
| pickup_year | integer | Year of pickup | Different from source_year |
| pickup_month | integer | Month of pickup | Different from source_month |
| hour_of_day | integer | Pickup hour 0–23 | Calendar feature |
| day_of_week | integer | Monday=0 through Sunday=6 | Calendar feature |
| is_weekend | boolean | Saturday or Sunday | Calendar feature |
| trip_duration_minutes | double | Validated duration / 60 | NULL for travel-ineligible trips |
| average_trip_speed_mph | double | Distance in miles divided by duration in hours | NULL for travel-ineligible trips |
| pickup_borough | string | Pickup borough name | TLC lookup |
| pickup_zone | string | Pickup zone name | TLC lookup |
| pickup_service_zone | string | Pickup service-zone label | TLC lookup |
| dropoff_borough | string | Drop-off borough name | TLC lookup |
| dropoff_zone | string | Drop-off zone name | TLC lookup |
| dropoff_service_zone | string | Drop-off service-zone label | TLC lookup |
| pickup_count | long | Number of eligible pickups for one zone-hour | Nonnegative, including zero |
| previous_hour_demand | long | Demand in preceding nominal hour | NULL at initial zone boundary |
| trailing_24h_mean | double | Mean including current hour and up to 23 prior hours | Descriptive, current-target leakage risk |
| previous_24h_mean | double | Mean over up to 24 preceding hours | Excludes current target |
