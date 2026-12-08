# Phase 3 — Analytical Dataset Design and Validation

## Project

NYC Taxi Demand & Travel-Time Analysis
COMP 644 — Big Data

**Implementation owner:** Phone
**Cross-reviewer:** Joey
**Status:** Implementation and full-data validation completed. Both analytical datasets are used in the project's exploratory analysis, machine learning, and historical streaming workflow.

## 1. Purpose

Phase 3 transforms the validated Phase 2 NYC TLC Yellow Taxi dataset into analytical Parquet datasets suitable for exploratory analysis, travel-time analysis, clustering, and hourly pickup-demand prediction.

The project covers January 2023 through December 2025.

## 2. Input Data

**Curated trip data:** `data/curated/trips/`

**Geographic reference:** `data/reference/taxi_zone_lookup.csv`

The curated dataset preserves standardized source fields, quality flags, eligibility indicators, and source-file provenance.

Phase 2 independently verified:

- Curated trips: 128,202,541
- Demand-eligible trips: 128,202,394
- Travel-time-eligible trips: 124,713,271
- Source-month partitions: 36

These are Phase 2 baseline values against which Phase 3 outputs are checked.

## 3. Trip-Features Dataset

**Path:** `data/analytical/trip_features/`

**Grain:** One record per curated Yellow Taxi trip.

**Partitioning:** `source_year` and `source_month`.

Important derived features include pickup hour, pickup date, pickup year/month, hour of day, day of week, weekend indicator, trip duration in minutes, and average trip speed in miles per hour.

Pickup and drop-off Taxi Zone, borough, and service-zone names are added using the TLC reference table.

Original eligibility flags and selected quality indicators are retained.

Travel-time-derived features are populated only for records satisfying `is_travel_eligible`.

## 4. Zone-Hour Demand Dataset

**Path:** `data/analytical/zone_hour_demand/`

**Grain:** One pickup Taxi Zone and nominal calendar-hour label per row.

**Partitioning:** `pickup_year` and `pickup_month`.

The primary demand variable is `pickup_count`, calculated from records satisfying `is_demand_eligible`.

The dataset includes:

- `previous_hour_demand`
- `trailing_24h_mean`
- `previous_24h_mean`
- `hour_of_day`
- `day_of_week`
- `is_weekend`

The current-inclusive trailing mean is intended for descriptive analysis and must not be used as a predictor of the same hour's target.

## 5. Key Distributed Transformations

### Transformation A — Broadcast Geographic Enrichment

The small TLC Taxi Zone reference table is broadcast during pickup and drop-off joins.

This avoids requiring the large trip dataset to participate in an unnecessary large reference join shuffle.

The lookup is validated to reject duplicate or missing primary keys.

### Transformation B — Zone-Hour Demand Aggregation

Eligible trip records are grouped by pickup location and actual pickup calendar hour.

Partial source-month aggregates are combined across source-file boundaries before constructing the final calendar grid.

This is necessary because a trip's source-file month can differ from its actual pickup month.

### Transformation C — Complete Calendar Grid

The implementation generates every combination of the reference Taxi Zones and nominal calendar-hour labels across the selected period.

Unobserved pickup counts are represented as zero within that grid.

### Transformation D — Spark Window Functions

The complete chronological zone-hour dataset is processed using partitioned Spark windows.

Windows are partitioned by pickup location and ordered by pickup hour.

They calculate previous-hour demand and historical 24-hour averages across month boundaries.

## 6. Storage and Scalability

Source-month partitioning supports bounded input processing. Analytical Parquet separates the reusable final datasets from raw input and temporary processing outputs.

The pipeline uses Spark DataFrames, broadcast joins, grouped aggregations, Parquet writes, and window operations.

Grouping and window sorting may involve significant shuffles. The current implementation runs in local Spark mode inside WSL, so successful local execution demonstrates the pipeline's design but does not establish cluster-scale performance.

## 7. Important Limitations

1. Observed pickup volume is not total latent taxi demand.
2. Yellow Taxi data does not represent every NYC transportation service.
3. Trip duration reflects recorded metered trip time, not passenger waiting time.
4. Average trip speed is derived from recorded trip distance and duration; it is not a direct measurement of road congestion.
5. Positive extreme distance and duration values remain for Phase 4 investigation.
6. Source timestamps use `timestamp_ntz`. The nominal calendar-hour representation does not separately identify repeated daylight-saving hours.
7. Zero recorded pickups are not necessarily evidence of zero unmet demand.
8. The 2025 policy environment may differ from earlier years; this analysis does not establish causal effects of congestion pricing.

## 8. Validation Evidence

Phase 3 was executed and validated on October 13, 2026.

### 8.1 Automated Testing

The combined Phase 2 and Phase 3 regression suite
passed all 14 tests.

The tests cover:

- Phase 2 schema and quality validation
- Temporal, duration, and speed features
- Geographic enrichment using broadcast joins
- Eligible pickup aggregation
- Leap-year calendar-hour generation
- Explicit zero-count hours
- Historical Spark window calculations
- Month-boundary window continuity
- Combining counts from different source months

The updated January 2023 sample was also rerun
successfully after the month-boundary changes.

### 8.2 Full Processing Results

The complete Phase 3 pipeline processed all 36
source months from January 2023 through December 2025.

| Metric | Verified value |
|---|---:|
| Source months | 36 |
| TLC lookup zones | 265 |
| Trip-feature rows | 128,202,541 |
| Demand-eligible trips | 128,202,394 |
| Travel-time-eligible trips | 124,713,271 |
| Zone-hour observations | 6,970,560 |
| Sum of hourly pickup counts | 128,202,394 |
| Zero-pickup zone-hours | 3,591,988 |

The full pipeline reported:

`PHASE 3 BUILD AND READBACK PASSED`

The final generated summary is:

`docs/phase3_summary.csv`

### 8.3 Independent Parquet Audit

A separate Spark audit read the persisted
analytical Parquet datasets.

It verified:

- All 36 source-month row counts against Phase 2
- Total trip-feature row count
- Demand and travel eligibility counts
- Zero missing pickup-zone names among
  demand-eligible records
- Zero missing drop-off-zone names among
  travel-time-eligible records
- Both timestamp columns' expected
  `timestamp_ntz` representation
- Full nominal calendar-hour range
- All 265 pickup zones
- Total zone-hour row count
- Total aggregated eligible pickups
- No NULL or negative pickup counts
- No duplicated zone-hour keys
- Correct previous-hour demand at the
  January 31 / February 1, 2023 boundary

The audit reported:

`INDEPENDENT PHASE 3 AUDIT PASSED`

### 8.4 Source-Month Boundary Conservation

The January 2023 source-month sample contained:

- 3,066,766 trip records
- 3,066,728 demand-eligible pickups
- 3,066,718 pickups inside the January
  calendar-hour grid

The additional 10 pickups were verified in
the February intermediate partition.

The new regression test also confirmed that
overlapping pickup counts originating from
different source months are combined correctly.

### 8.5 Evidence Locations

Tracked full-data validation summary:

- `docs/phase3_summary.csv`

Generated sample validation summary, excluded from Git:

- `outputs/tables/phase3_summary_sample.csv`

Sample execution remains available for representative validation. The full-data summary records the completed 36-month analytical build.

Source code:

- `src/nyc_taxi/features.py`
- `src/nyc_taxi/geography.py`
- `src/nyc_taxi/aggregation.py`
- `scripts/03_build_aggregates.py`
- `scripts/03_audit_analytical.py`

Local execution logs, excluded from Git:

- `outputs/logs/phase3_sample.log`
- `outputs/logs/phase3_full.log`
- `outputs/logs/phase3_independent_audit.log`

These verification results establish the persisted datasets' principal structural, schema, coverage, and arithmetic properties.

They do not establish causal transportation relationships or physical plausibility of all extreme trip-level observations.

### 8.6 Complete Calendar Coverage Audit

On October 14, 2026, a separate Spark check read the persisted zone-hour demand Parquet dataset.

The audit verified:

- All 36 expected pickup calendar months exist.
- Each calendar month's row count equals the
  actual number of days times 24 hours times 265 zones.
- All 265 pickup zones are represented.
- Each zone has 26,304 nominal hourly observations.
- No zone has an incomplete nominal-hour timeline.

Result:

`PHASE 3 CALENDAR COVERAGE PASSED`

Evidence:

`outputs/logs/phase3_calendar_audit.log`

The evidence is retained locally because
`outputs/` is excluded from Git.

## 9. Analytical Dataset Usage

The analytical layer provides two validated datasets for downstream analysis and modeling.

| Dataset | Grain | Primary use |
|---|---|---|
| `trip_features` | One curated trip | Travel duration, trip distance, derived speed, geographic analysis, clustering features, and historical streaming replay |
| `zone_hour_demand` | One reference zone and nominal calendar hour | Temporal demand analysis, clustering features, historical demand statistics, and demand prediction |

Exploratory analysis uses both analytical datasets.

Travel-time and speed analysis use records marked `is_travel_eligible`.

Observed demand represents eligible recorded Yellow Taxi pickups rather than unmet transportation demand.

Zero-pickup zone-hours are explicitly represented.

The current-inclusive `trailing_24h_mean` is excluded from same-hour demand prediction. The prediction implementation uses strictly historical demand windows.

Timezone-naive timestamps are interpreted using nominal calendar-hour labels, with daylight-saving limitations.

Observed full-build storage sizes on October 13, 2026:

- Trip features: approximately 3.9 GB.
- Zone-hour demand: approximately 31 MB.

Large analytical datasets are stored locally and excluded from Git. Reproduction instructions are provided in the [root README](../README.md).

Additional exclusions or changes to eligibility rules require documented justification and validation.