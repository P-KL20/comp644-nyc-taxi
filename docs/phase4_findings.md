# Phase 4 — Exploratory findings

Status: Phase 4 implementation completed. The command-line EDA runner was independently reproduced by Phone on November 13, 2026, using WSL Ubuntu and an isolated Python 3.12 environment. The run passed its built-in validation checks, produced eight figures and eighteen CSV tables, and the existing fourteen automated tests passed. Final visual inspection and analytical reviewer acceptance are documented below.

## Scope and reproducibility

Phase 4 analyzes January 2023 through December 2025 using the validated analytical Parquet datasets. Spark produced the analytical datasets; DuckDB queries them locally, pandas holds the small summaries, and matplotlib/seaborn create the figures. DuckDB EDA does not demonstrate distributed execution.

The inputs contain 128,202,541 trip rows and 6,970,560 zone-hours across 265 zones. Demand analysis counts 128,202,394 eligible recorded pickups, retaining 3,591,988 zero-pickup zone-hours. Travel analysis uses the existing `is_travel_eligible` flag, covering 124,713,271 trips.

The [notebook](../notebooks/phase4_eda.ipynb) explains the analysis. Both it and the [runner](../scripts/04_run_eda.py) call the [shared analysis functions](../src/nyc_taxi/travel_analysis.py). Follow the [README setup instructions](../README.md#phase-4-eda) to reproduce the tables and figures. Generated `outputs/` artifacts and source datasets are excluded from Git; the evidence filenames below identify reproducible local outputs.

## Temporal pickup patterns

Citywide counts are summed across zones within each calendar hour before averaging by hour of day. Each pooled hour-of-day average uses 1,096 calendar dates.

- The highest pooled average occurs during **18:00–19:00**, with **8,333 recorded pickups** per citywide hour. The lowest is **04:00–05:00**, with **750**.
- Weekday and weekend curves use separate denominators (783 weekdays and 313 weekend dates). Both peak during 18:00–19:00, but weekends have substantially higher early-morning activity. At 00:00–01:00, the means are **6,387** on weekends and **2,327** on weekdays.
- The seven-day heatmap identifies **Thursday, 18:00–19:00** as the highest day-hour mean, at **9,557**. Monday through Saturday each peak at 18:00; Sunday peaks at 00:00. Midnight belongs to the new calendar day.
- **May 2025** has the highest monthly total and daily average: **4,591,844 pickups**, or **148,124 per day**. **August 2023** is lowest: **2,824,201**, or **91,103 per day**. Daily normalization accounts for month length, including leap-year February, but not weekday composition or holidays.

Evidence tables: `hourly_citywide_pickups.csv`, `weekday_weekend_hourly_pickups.csv`, `weekday_hour_pickups.csv`, `monthly_citywide_pickups.csv`.

## Geographic concentration

The reference lookup has 265 unique IDs and every demand zone matches. Joining the aggregated zone results preserves all pickups. Special categories remain included: Unknown, Outside of NYC, and EWR. Missing reference labels are handled for display only.

- **Manhattan:** **112,028,404 pickups (87.38%)**.
- **Queens:** **12,291,972 (9.59%)**.
- **JFK Airport (ID 132)** is the highest-volume individual zone, with **6,044,717 pickups (4.71%)**. The top 15 zones account for **49.86%** of all eligible pickups.

These are pickup counts, not rates adjusted for population, zone area, taxi supply, or other transportation services. Evidence tables: `zone_pickup_totals.csv`, `borough_pickup_totals.csv`.

## Travel distributions and recording extremes

All travel-eligible rows have positive, finite, nonmissing duration, distance, and derived speed. Approximate medians are **13.2 minutes**, **1.84 miles**, and **9.48 mph**. Logarithmic histograms retain the full observed ranges.

Eligibility does not guarantee physical plausibility. The largest recorded distance is 398,608.62 miles in 14 minutes; the longest duration is about 10.3 days for 2.5 miles. These examples warrant investigation but do not identify the origin of the problem or correct replacement values.

Step 8's round diagnostic thresholds are exploratory choices: duration below 1 minute, above 120 minutes, or above 1,440 minutes; distance above 100 miles; and speed above 80 or 100 mph. Their union flags **608,766 trips (0.4881%)**. The criteria overlap and do not classify every flagged trip as invalid.

The sensitivity analysis compares the original population with two explicitly defined candidate restrictions:

| Candidate | Additional conditions | Trips omitted from that calculation |
|---|---|---:|
| Broad upper limits | Duration ≤1,440 min; distance ≤100 miles; speed ≤100 mph | 44,476 (0.0357%) |
| Narrower limits | Duration 1–120 min; distance ≤100 miles; speed ≤80 mph | 608,766 (0.4881%) |

The broad candidate changes mean distance from **5.56 to 3.49 miles**, and mean derived speed from **20.08 to 11.11 mph**, while medians remain near 1.84 miles and 9.48 mph. A small extreme tail therefore strongly affects these means. This is evidence of sensitivity, not validation of either threshold set. Multiple restrictions change together, so individual effects are not isolated. Source files and eligibility flags remain unchanged; neither candidate is adopted for the main travel comparisons.

Evidence tables: `travel_distribution_summary.csv`, `travel_extreme_examples.csv`, `travel_outlier_diagnostics.csv`, `travel_sensitivity_counts.csv`, `travel_sensitivity_summary.csv`.

## Distance and weekday travel duration

Distance-band summaries show increasing median duration across ordinary bands. A full-range two-dimensional histogram retains every eligible trip and exposes anomalous distance-duration combinations. Its 60 mph reference is arithmetic guidance, not an exclusion rule.

### Pearson correlation and outlier sensitivity

Pearson correlation between recorded trip distance and duration was calculated using DuckDB over the validated `trip_features` analytical dataset.

| Population | Eligible trips | Pearson r |
|---|---:|---:|
| Original travel-eligible population | 124,713,271 | 0.0036 |
| Broad sensitivity limits | 124,668,795 | 0.3277 |

The broad sensitivity scenario applies upper limits of 1,440 minutes for duration, 100 miles for distance, and 100 mph for derived speed. These combined restrictions exclude 44,476 trips (0.0357%).

The full travel-eligible population exhibited virtually no linear correlation, whereas the sensitivity population exhibited a moderate positive linear correlation. Pearson r increased by approximately 0.3241, demonstrating that the measured linear relationship is sensitive to extreme observations and the combined restrictions.

Because multiple restrictions were applied simultaneously, the comparison does not isolate the effect of any individual restriction or establish causation.

All population-count, numerical-validity, and coefficient-range validation checks passed. The thresholds remain exploratory and were not adopted as additional cleaning rules or used to modify machine-learning inputs.

Evidence: `outputs/tables/distance_duration_correlation.csv` and `docs/phase4_distance_duration_correlation.csv`.

Reproduction: Step 10.1 of `notebooks/phase4_eda.ipynb`.

The weekday comparison uses exploratory windows **07:00–10:00** and **16:00–19:00**, with all other weekday hours as the reference group. The morning window is a conventional exploratory choice; the PM window includes the observed 18:00 pickup maximum. Neither is an official congestion definition. Weekends are counted separately; holidays retain their calendar weekday. All comparisons retain the original travel-eligible baseline.

| Distance band | AM median (min) | PM median (min) | Other weekday median (min) |
|---|---:|---:|---:|
| (2, 5] miles | 17.7 | 19.9 | 17.5 |
| (5, 10] miles | 27.3 | 30.9 | 25.1 |
| (10, 20] miles | 45.5 | 53.8 | 39.7 |

PM-window medians exceed the other two periods in every band up to 100 miles. The grouped dot plot uses unconnected markers because the bands are unequal-width categories. The anomalous above-100-mile band remains visible for diagnosis.

Banding does not hold exact routes or distances constant, and other weekday hours mix overnight and midday trips. The results describe associations, not causal congestion effects or passenger waiting time. Evidence tables: `distance_duration_bands.csv`, `distance_duration_bins.csv`, `pickup_period_distance_duration.csv`, `pickup_period_population_counts.csv`.

## Limits

Recorded Yellow Taxi pickups do not measure latent or unmet demand. Travel duration is recorded trip time; speed is derived from distance and duration. Nominal timezone-naive hours do not distinguish repeated daylight-saving hours. Results pool years and seasons, and 2025 comparisons do not establish policy causation. The current-inclusive demand rolling mean must not predict its own hour's target.

## Final Independent Review

**Review date:** 2026-11-13
**Implementation owner:** Joey Soliman
**Independent reviewer:** Phone Pyae Zaw

### Reproducibility

- Environment: WSL2 Ubuntu, Python 3.12.3
- EDA runner: PASSED
- Generated figures: 8
- Generated CSV tables: 18
- Existing automated tests: 14 passed
- Reconciled against Phase 3 analytical outputs

### Visual Inspection

All eight figures passed inspection.

### Numerical and Analytical Review

Generated CSV results match the reported findings.

### Outlier Policy

The Phase 4 sensitivity experiments investigated unusual positive distances, durations, and speeds.

No new cleaning exclusions were adopted during Phase 4. The Phase 2 eligibility definitions and underlying analytical datasets remain unchanged.

### Limitations

- Observed pickups do not measure unmet demand.
- Duration and speed do not directly measure congestion.
- Timezone-naive hours have daylight-saving limitations.
- 2025 comparisons are descriptive rather than causal.
- Extreme records remain a data-quality limitation.

### Final Reviewer Decision

ACCEPTED