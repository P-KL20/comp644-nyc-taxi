# COMP 644 — Phase 3 to Phase 4 Handoff

**Project:** NYC Taxi Demand & Travel-Time Analysis

**Phase 3 owner:** Phone
**Phase 4 owner:** Joey
**Status:** Phase 3 technically validated; Joey's data-access verification and acceptance completed.

## 1. Available Analytical Datasets

### Trip Features

Path: `data/analytical/trip_features/`

Grain: One curated trip per record.

Use this dataset for trip-duration analysis, average-speed analysis, pickup/drop-off geographic analysis, and travel-related distributions.

Important columns:

- `tpep_pickup_datetime`
- `tpep_dropoff_datetime`
- `PULocationID`
- `DOLocationID`
- `pickup_borough`
- `pickup_zone`
- `dropoff_borough`
- `dropoff_zone`
- `trip_distance`
- `trip_duration_minutes`
- `average_trip_speed_mph`
- `is_demand_eligible`
- `is_travel_eligible`
- Selected Phase 2 quality indicators

When analyzing duration and speed, use the travel-time eligibility flag and document any additional justified exclusions.

### Zone-Hour Demand

Path: `data/analytical/zone_hour_demand/`

Grain: One pickup zone and nominal calendar-hour label.

Use this dataset for hourly/weekday trends, high-demand periods, zone-level pickup patterns, and later hourly demand modeling.

Important columns:

- `PULocationID`
- `pickup_hour`
- `pickup_count`
- `hour_of_day`
- `day_of_week`
- `is_weekend`
- `previous_hour_demand`
- `trailing_24h_mean`
- `previous_24h_mean`

The primary measure of demand is recorded eligible Yellow Taxi pickups, not all latent transportation demand.

## 2. Interpretation Requirements

- Trip duration is recorded trip time, not passenger waiting time.
- Longer trips are not automatically evidence of worse travel conditions.
- Average speed is derived from recorded distance and duration.
- Positive extreme values are intentionally retained for Phase 4 outlier investigation.
- Zero pickup counts are explicitly filled within the complete nominal grid.
- Taxi Zones describe geographic areas, not exact trip coordinates.
- The current-inclusive 24-hour mean is not a leakage-safe same-hour prediction feature.
- Timestamp values are timezone-naive, with daylight-saving limitations.
- Comparisons involving 2025 should acknowledge the changed policy environment without making unsupported causal claims.

## 3. Phase 4 Deliverables

Joey will implement and validate:

1. Hourly, weekday, weekend, and monthly pickup-demand analysis.
2. Geographic pickup-demand analysis by zone and borough.
3. Trip-duration and average-speed distributions.
4. Distance-duration relationships and documented outlier investigation.
5. Peak-hour versus off-peak travel-time comparisons.
6. At least three publication-quality visualizations, as specified in the team execution plan.
7. Evidence-based findings, caveats, and reproducible analysis code.

## 4. Phase 3 Verification

Phase 3 full-data technical validation completed on October 13, 2026.

| Verification item | Status | Evidence |
|---|---|---|
| All 36 source months processed | Passed | phase3_full.log |
| Full trip-feature dataset | Passed | 128,202,541 rows |
| Full zone-hour dataset | Passed | 6,970,560 rows |
| Demand-eligible trips | Passed | 128,202,394 |
| Travel-time-eligible trips | Passed | 124,713,271 |
| Total hourly pickups | Passed | 128,202,394 |
| Explicit zero-hour counts | Passed | 3,591,988 |
| Automated regression tests | Passed | 14 tests |
| Month-boundary carryover | Passed | 10 sample pickups verified |
| Independent Parquet audit | Passed | phase3_independent_audit.log |
| Source-month reconciliation | Passed | All 36 months match Phase 2 |
| Geography completeness | Passed | No eligible records missing required geographic names |
| Duplicate zone-hour keys | Passed | None found |
| Data access for Joey | Completed | To verify |
| Joey's schema review | Completed | To verify |
| Joey's handoff acceptance | Completed | To verify |
| Full calendar coverage | Passed | 36 months; 265 zones; 26,304 nominal hours per zone; phase3_calendar_audit.log |

### Dataset Sizes at Full Build

- Trip features: approximately 3.9 GB
- Zone-hour demand: approximately 31 MB

These sizes are observed local disk usage
from the October 13, 2026 build.

### Reproducibility

The large analytical Parquet files are
stored locally and excluded from Git.

Rebuild instructions and the exact dependency
environment must remain available in README.md.

Joey must either reproduce these outputs or
receive verified copies separately.

### Remaining Handoff Actions

- Confirm Joey can read both complete Parquet datasets.
- Confirm the schemas and expected row counts.
- Review filtering, timestamp, and leakage limitations.
- Record Joey's review and acceptance.

## 5. Ownership and Collaboration

Phone is responsible for correcting issues in the Phase 3 analytical pipeline.

Joey is responsible for Phase 4 exploratory analysis and travel-time results.

Both team members must understand the overall architecture, data grains, transformation choices, eligibility rules, validation results, analysis methodology, and project limitations.

Any new filtering or outlier treatment in Phase 4 must be documented and reviewed.

**Phase 3 technical verification:** Passed on 2026-10-13.

**Phase 3 implementation owner sign-off:** Complete. Integrated into main on 2026-10-14 through PR #3.

**Phase 4 handoff acceptance by Joey:** Completed.