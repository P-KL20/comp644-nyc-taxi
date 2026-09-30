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

## Phase 1 Schema Audit Summary

The raw data is not represented by one identical schema across every monthly file.

Three raw schema variants were observed:

1. January 2023
2. February 2023 through December 2024
3. January 2025 through December 2025

Important differences observed during Phase 1 include:

- January 2023 stores several identifier/count fields using different numeric Spark types than later files.
- January 2023 uses `airport_fee`, while later files use `Airport_fee`.
- 2025 files contain an additional `cbd_congestion_fee` field.
- These raw differences are documented here but are not standardized during Phase 1.
- Canonical schema decisions and type harmonization will be performed during Phase 2.

## Raw Variables

| Field | TLC Meaning / Interpretation | Project Use | Actual Raw Spark Type(s) | Phase 1 Notes |
|---|---|---|---|---|
| `VendorID` | Code identifying the technology provider associated with the trip record | Data-quality/provenance context; not a primary modeling variable | `int`, `bigint` | January 2023 differs from later files |
| `tpep_pickup_datetime` | Date/time when the taximeter was engaged | Pickup time; temporal analysis; demand aggregation | `timestamp_ntz` | Core project field |
| `tpep_dropoff_datetime` | Date/time when the taximeter was disengaged | Used later to derive trip duration | `timestamp_ntz` | Core project field |
| `passenger_count` | Number of passengers recorded for the trip | Descriptive and data-quality analysis | `bigint`, `double` | January 2023 differs from later files |
| `trip_distance` | Trip distance in miles reported by the taximeter | Travel-time analysis and later derived average trip speed | `double` | Must be validated during Phase 2 |
| `RatecodeID` | Code identifying the final rate category applied to the trip | Descriptive/data-quality context | `bigint`, `double` | January 2023 differs from later files |
| `store_and_fwd_flag` | Indicates whether the trip record was temporarily stored before transmission | Data-quality/descriptive context | `string` | Not central to the research question |
| `PULocationID` | TLC Taxi Zone identifier where the meter was engaged | Pickup geography and observed demand location | `int`, `bigint` | Categorical identifier; January 2023 differs in raw type |
| `DOLocationID` | TLC Taxi Zone identifier where the meter was disengaged | Drop-off geography | `int`, `bigint` | Categorical identifier; January 2023 differs in raw type |
| `payment_type` | Code representing the recorded payment method | Descriptive analysis if needed | `bigint` | Not a primary demand predictor |
| `fare_amount` | Meter-calculated time-and-distance fare | Available source variable; not central to current research question | `double` | Not planned as a forward-looking demand predictor |
| `extra` | Additional miscellaneous charges/surcharges recorded for the trip | Source-data documentation | `double` | Not central to core analysis |
| `mta_tax` | MTA-related tax recorded for the trip | Source-data documentation | `double` | Not central to core analysis |
| `tip_amount` | Recorded tip amount | Source-data documentation | `double` | Cash tips may not be fully represented |
| `tolls_amount` | Total toll amounts recorded for the trip | Source-data documentation | `double` | Not central to core analysis |
| `improvement_surcharge` | Improvement surcharge recorded for the trip | Source-data documentation | `double` | Not central to core analysis |
| `total_amount` | Total recorded amount charged for the trip | Source-data documentation | `double` | Not planned as a demand-model predictor |
| `congestion_surcharge` | Congestion-related surcharge amount recorded for the trip | Source-data documentation | `double` | Monetary charge, not a direct measure of traffic congestion |
| `airport_fee` / `Airport_fee` | Airport-related fee field present in the Yellow Taxi records | Source-data documentation and schema harmonization requirement | `double` | January 2023 uses `airport_fee`; later schemas use `Airport_fee` |
| `cbd_congestion_fee` | 2025 Congestion Relief Zone-related per-trip charge | 2025 schema/policy context only unless later analysis justifies use | `double` | Present only in 2025 raw files; not a direct measurement of traffic congestion |

## Taxi Zone Lookup Variables

| Field | Meaning | Actual Spark Type | Project Use |
|---|---|---|---|
| `LocationID` | TLC Taxi Zone identifier | `int` | Join key for pickup/drop-off location IDs |
| `Borough` | Borough associated with the Taxi Zone | `string` | Borough-level geographic analysis |
| `Zone` | Taxi Zone name | `string` | Human-readable geographic analysis |
| `service_zone` | TLC service-zone category | `string` | Supporting geographic context |

## Phase 2 Follow-Up

Phase 2 will define and validate the canonical schema used by the curated dataset.

That work will include:

- consistent numeric types,
- resolution of `airport_fee` versus `Airport_fee`,
- handling of the 2025-only `cbd_congestion_fee`,
- null and invalid-value profiling,
- timestamp and duration validation,
- distance validation,
- location-ID validation,
- duplicate analysis.

No raw schema difference is silently corrected in this Phase 1 document.