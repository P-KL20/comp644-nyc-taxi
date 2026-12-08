# Phase 5 — Machine Learning Findings

**Project:** NYC Taxi Demand & Travel-Time Analysis
**Course:** COMP 644 — Big Data
**Analysis period:** January 2023–December 2025
**Status:** Implementation, experiment execution, saved-output validation, and GitHub integration completed.

GitHub integration: PR #5, merged November 24, 2026. Independent technical review is recorded separately in `docs/peer_contribution_summary.md`.

## 1. Objective and Scope

Phase 5 applies Apache Spark MLlib to the validated Phase 3 analytical datasets to investigate taxi-zone similarities and predict observed hourly Yellow Taxi pickups.

The milestone contains two complementary tasks:

- **Descriptive K-Means clustering:** Group pickup zones according to recorded demand and travel-time characteristics.
- **Supervised hourly demand prediction:** Compare a historical-average baseline, Linear Regression, and Random Forest Regression.

Observed taxi demand is operationally defined as the number of demand-eligible recorded Yellow Taxi pickups. It does not measure latent or unmet transportation demand.

## 2. Input Data

The supervised modeling input is the validated 2023–2025 zone-hour Parquet dataset.

| Characteristic | Verified count |
|---|---:|
| Zone-hour observations | 6,970,560 |
| Taxi Zones | 265 |
| Demand-eligible pickups | 128,202,394 |
| Zero-pickup zone-hours | 3,591,988 |
| Nonzero-pickup zone-hours | 3,378,572 |

The trip-feature Parquet dataset supplies travel-eligible duration observations used for clustering.

Phase 5 does not modify the existing Phase 2 eligibility definitions or Phase 3 analytical datasets.

## 3. K-Means Feature Engineering

One clustering observation represents one TLC pickup zone.

The features are:

1. Mean hourly pickup count.
2. Standard deviation of hourly pickup count.
3. Weekend pickup share.
4. Evening pickup share.
5. Overnight pickup share.
6. Median travel-eligible trip duration, with a documented median-imputation strategy where missing.

Hourly pickup statistics include zero-demand observations.

The trip-duration feature uses an approximate median to reduce sensitivity to extreme positive trip durations identified during Phase 4.

Two zones lack valid trip-duration summaries; their missing values are recorded and imputed using the median of observed zone medians.

The six numerical features are standardized before clustering.

## 4. K-Means Evaluation

Spark MLlib K-Means was evaluated using candidate K values from 2 through 6. The evaluation metric was squared-Euclidean silhouette.

| K | Silhouette |
|---|---:|
| 2 | 0.6657 |
| 3 | 0.7043 |
| 4 | 0.4734 |
| 5 | 0.4086 |
| 6 | 0.3390 |

K = 3 achieved the highest observed silhouette among the evaluated candidates.

## 5. Cluster Characteristics

| Cluster | Zones | Recorded pickups | Mean hourly pickups per zone | Mean of zone median trip durations (minutes) |
|---|---:|---:|---:|---:|
| 0 | 212 | 14,583,468 | 2.62 | 23.83 |
| 1 | 15 | 4,236,447 | 10.74 | 16.74 |
| 2 | 38 | 109,382,479 | 109.43 | 13.17 |

**Cluster 0** contains many relatively low-volume taxi zones, with longer zone-level median trip durations on average.

**Cluster 1** contains a smaller group with a comparatively strong weekend pickup share, approximately 56% when averaging the individual zone shares. Several included areas are associated with evening and weekend activity; the cluster should be described in terms of its recorded patterns rather than assumed passenger intent.

**Cluster 2** contains high-volume pickup zones, including major Manhattan activity areas and JFK Airport. The group contains the largest share of recorded pickups.

These clusters are descriptive groupings, not causal explanations or direct measures of congestion. Cluster interpretation also requires reviewing individual zone assignments and the two imputed duration values.

## 6. Demand Prediction Protocol

One supervised observation represents a taxi zone during a nominal calendar hour.

The prediction target is `pickup_count`.

The supervised methods are:

- Historical mean by pickup zone, weekday, and hour.
- Linear Regression.
- Random Forest Regression.

The primary selection metric is validation MAE, with RMSE used as an additional diagnostic.

## 7. Chronological Evaluation

| Split | Period | Observations |
|---|---|---:|
| Training | January 2023–June 2024 | 3,478,920 |
| Validation | July–December 2024 | 1,170,240 |
| Final refit | January 2023–December 2024 | 4,649,160 |
| Test | January–December 2025 | 2,321,400 |

The prediction task assumes rolling one-hour-ahead availability of observed historical pickup counts.

The current-inclusive `trailing_24h_mean` is excluded from predictors.

The demand model uses previous-hour and previous-24-hour information, calendar encodings, weekend information, and a training-derived zone historical mean.

The zone historical mean is fitted from the training interval, with leave-one-out encoding for training observations and a frozen training-period profile for evaluation observations.

## 8. Model Configuration

The baseline and Linear Regression use all training observations.

Linear Regression uses standardized numerical features, L2 regularization with `regParam=0.1`, and a maximum of 50 iterations.

Random Forest uses 20 trees, maximum depth 8, maximum bins 32, and a deterministic 5% hash sample of training observations.

A 10% Random Forest training-sample experiment was also performed. Its validation MAE was 4.7752, compared with 4.7489 at 5%. Therefore, the 5% configuration is retained for final reporting based on validation performance and lower training cost.

Both configurations were previously evaluated on the test set. Those test results were not used as the stated configuration-selection criterion.

## 9. Validation Results

| Model | MAE | RMSE |
|---|---:|---:|
| Historical baseline | 4.4464 | 15.5677 |
| Linear Regression | 5.1020 | 14.8556 |
| Random Forest (5%) | 4.7489 | 17.5756 |

The historical-average baseline achieved the lowest validation MAE.

Linear Regression achieved the lowest validation RMSE.

According to the predefined MAE selection rule, the historical baseline is the preferred method.

## 10. Held-Out 2025 Results

| Model | MAE | RMSE |
|---|---:|---:|
| Historical baseline | 5.9711 | 17.8389 |
| Linear Regression | 5.9870 | 16.5698 |
| Random Forest (5%) | 5.6781 | 20.1146 |

Random Forest produced the lowest test MAE, while Linear Regression produced the lowest test RMSE.

The test results do not retroactively change the validation-based selection decision.

The difference between validation and test performance may reflect changes in the underlying pickup patterns, including temporal distribution shift, but this experiment does not identify causal effects of the 2025 congestion-pricing policy.

## 11. Computational Considerations

The experiments were run in local Spark using the existing analytical Parquet datasets.

The Random Forest training subset was used to limit computational cost, while evaluation was conducted on the entire validation and test datasets.

This is a local distributed-processing experiment, not evidence of having benchmarked a multi-node cluster.

Additional scale testing could examine larger training samples, executor resources, Spark partitioning, and model-fitting costs.

## 12. Limitations

The analysis is limited to recorded Yellow Taxi trips and does not estimate unserved demand.

The zone-hour dataset represents nominal calendar hours, not a complete reconstruction of repeated or skipped daylight-saving hours.

Large differences in demand across zones and the substantial number of zero-pickup hours mean aggregate metrics can conceal variation across demand regimes.

The historical zone-mean feature is a fitted training statistic, not a strictly expanding per-hour statistic for every training row.

The forecasting evaluation assumes observed previous-hour pickups become available before each subsequent prediction.

The 2025 evaluation occurs under potentially changed transportation conditions. No causal policy conclusion is supported by the models.

The 5% Random Forest training sample is a computational constraint and may limit model performance.

## 13. Reproducibility Evidence

**Code**
- `src/nyc_taxi/clustering.py`
- `src/nyc_taxi/demand_model.py`
- `scripts/05_run_clustering.py`
- `scripts/06_run_demand_models.py`
- `tests/test_model_data.py`

**Saved results**
- `docs/phase5_kmeans_scores.csv`
- `docs/phase5_zone_clusters.csv`
- `docs/phase5_cluster_summary.csv`
- `docs/phase5_demand_metrics.csv`
- `docs/phase5_demand_metrics_rf10_exploratory.csv`

**Local artifacts**
- `outputs/models/phase5_*`
- `outputs/logs/phase5_*.log`

On November 19, 2026, the full automated test suite passed 18 tests. An independent saved-output consistency audit passed, and the four saved Spark models were successfully deserialized in the WSL environment. The final 5% Random Forest execution log and saved metrics agree.

## 14. Implementation and Technical Verification

**Implementation and experiment execution:** Phone.

The machine-learning implementation was integrated into the shared repository through PR #5 on November 24, 2026. Independent peer-review evidence is maintained separately in the team contribution summary.

**Technical verification:** Implementation, experiments, saved-output checks, automated tests, model-load verification, and GitHub integration completed.