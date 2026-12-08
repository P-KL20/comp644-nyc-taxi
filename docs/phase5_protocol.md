# Phase 5 Machine-Learning Protocol

**Scope:** NYC TLC Yellow Taxi, 2023–2025. Phase 5 uses the existing audited Phase 3 analytical Parquet; no raw/curated rebuild and no new travel filtering. Weather and trip-duration prediction are outside this milestone.

## Goals and grains

- **Descriptive clustering:** one row per TLC pickup zone (265 known zones). Use full 2023–2025 zone-hour pickup history and per-zone **travel-eligible trip median duration**. `is_travel_eligible` is a Phase 2/3 rule. The zone-level median is used because positive extreme durations were preserved and identified in Phase 4. Features: mean/stddev hourly pickups (including zero-hour records), weekend/evening/overnight shares of pickup counts, median valid duration (missing values across zones imputed with the observed median of zone medians; missingness recorded). StandardScaler (mean+standard deviation), Spark KMeans K=2..6, Spark squared-Euclidean silhouette; interpret group composition before making claims. Uses all years **only for description**; do not feed these full-period clusters into held-out 2025 forecasting.
- **Supervised demand:** one row per pickup zone per nominal calendar hour. Target `pickup_count` (recorded eligible pickups, not latent/unmet demand). Evaluate a zone-by-weekday-by-hour historical mean, linear regression, and random forest regression using MAE and RMSE. Retain zero-demand observations.

## Temporal evaluation

1. **Train:** Jan 1, 2023 through June 30, 2024.
2. **Validation:** July 1 through Dec 31, 2024. Use validation only to compare candidates and choose the preferred method by MAE (RMSE as diagnostic).
3. **Refit:** Jan 1, 2023 through Dec 31, 2024.
4. **Locked test:** Jan 1 through Dec 31, 2025. Report test results for all three methods; do not choose model or tuning by 2025 scores.

**Forecast information assumption:** at the beginning of hour *t*, completed observed counts through hour *t-1* are available. Predictions are **rolling one-hour-ahead**, not a full-year-ahead forecast made on Dec 31, 2024. Therefore `previous_hour_demand` and `previous_24h_mean` may use previously observed records in the validation/test periods, but must not use hour *t* or future hours. `trailing_24h_mean` includes hour *t* and is forbidden as a same-hour predictor. If the required deployment horizon differs, redesign features and evaluation before drawing conclusions.

**Predictors:** previous hour's count, prior-24-hour mean, zone historical mean computed only on training period with leave-one-out encoding for training rows, sine/cosine hour/day/month, weekend, and missing-history indicator. Zone IDs themselves are not treated as continuous numbers. All engineered predictors are observable or train-derived at forecast time. No 2025 outcomes enter the train-derived zone mean or baseline.

**Training and computational scope:** baseline and linear regression use all training zone-hours. RF initially uses a deterministic 5% hash sample *of the training split only*, with 20 trees, max depth 8, maxBins 32; evaluate on the **entire** validation/test splits. This is a local-compute constraint, not a dataset cleaning decision. Report the sample percentage/count in the experiment log. Tune the RF sample rate only on validation if resources allow.

**Output handling:** predicted negative values are clamped to zero before computing MAE/RMSE because a count is nonnegative. Each zone-hour has equal weight in the aggregate metrics. Future analysis can add performance by demand regime/zone volume; this is not part of the initial gate. Do not claim causal effects of 2025 congestion pricing.

## Reproducibility

- Source: `data/analytical/zone_hour_demand/`, `data/analytical/trip_features/` and `data/reference/taxi_zone_lookup.csv`.
- Code: `src/nyc_taxi/demand_model.py`, `src/nyc_taxi/clustering.py`, `scripts/05_run_clustering.py`, `scripts/06_run_demand_models.py`, `tests/test_model_data.py`.
- Generated small trackable results (only after successful local run): `docs/phase5_kmeans_scores.csv`, `docs/phase5_zone_clusters.csv`, `docs/phase5_cluster_summary.csv`, `docs/phase5_demand_metrics.csv`.
- Generated untracked artifacts: `outputs/models/phase5_*`, `outputs/logs/phase5_*.log`.
- Validate 6,970,560 zone-hours, 128,202,394 pickups, 3,591,988 zero hours and split counts 3,478,920 train; 1,170,240 validation; 4,649,160 refit; 2,321,400 test.

## Team integration

Phone: primary prediction implementation and regression evaluation. Joey: primary clustering interpretation and independent review of leakage/chronology and reproduction. Both independently review scripts, tests, saved results and explain the entire pipeline. Git commits must reflect actual work.

## Status

Implementation and full-data model execution completed on November 19, 2026. K-Means scores, cluster assignments, chronological regression metrics, and model artifacts were generated. The saved-output audit passed, the Spark model-deserialization check passed for all four saved models, and the complete automated test suite passed 18 tests on November 19, 2026. The machine-learning implementation was merged into the shared repository through PR #5 on November 24, 2026. Independent technical review is documented separately in the team contribution summary.