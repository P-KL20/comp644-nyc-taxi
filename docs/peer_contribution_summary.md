# COMP 644 — Team Contributions

**Project:** NYC Taxi Demand & Travel-Time Analysis

**Members:** Phone Pyae Zaw and Joey Soliman

## Completed and Assigned Work

| Project Component | Phone | Joey |
|---|---|---|
| Environment and GitHub setup | Implemented and verified | Peer review completed |
| Data acquisition and raw schema audit | Implemented and verified | Peer review completed |
| Data cleaning and validation | Implemented and verified | Peer review completed |
| Feature engineering | Implemented and tested | Peer review completed |
| Taxi Zone enrichment and Spark broadcast joins | Implemented and tested | Peer review completed |
| Zone-hour demand aggregation and Spark window transformations | Implemented and tested | Peer review completed |
| Phase 3 integration and data validation | Completed full build and independent technical checks | Peer review and dataset acceptance completed |
| Exploratory data analysis | Independent reproduction, numerical validation, figure inspection, and review completed | Implementation owner — completed |
| Trip-duration and travel-time analysis | Independent reproduction, numerical validation, figure inspection, and review completed | Implementation owner — completed |
| Phase 4 visualizations | Independent reproduction, numerical validation, figure inspection, and review completed | Implementation owner — completed |
| Phase 5 K-Means clustering | Implemented, executed, and evaluated candidate K values | Independent review pending |
| Phase 5 historical demand baseline | Implemented and evaluated using chronological data splits | Independent review pending |
| Phase 5 Linear Regression | Implemented, trained, and evaluated | Independent review pending |
| Phase 5 Random Forest Regression | Implemented, trained, evaluated, and compared 5% and 10% training samples | Independent review pending |
| Phase 5 automated tests and validation | Implemented model-data tests and verified saved numerical outputs | Independent review pending |
| Phase 5 experiment results and documentation | Prepared model results, findings, experiment records, and reproducibility documentation | Independent review pending |
| Phase 5 integration and acceptance | Final documentation, review, and GitHub integration in progress | Independent acceptance pending |
| Phase 6 Spark Structured Streaming | Independently reproduced the historical replay, verified streaming counts against Phase 3 batch output, validated checkpoint restart, and reviewed integration | Implemented the historical replay preparation, producer, Spark Structured Streaming consumer, hourly pickup aggregation, checkpointing, and verification workflow |

## Collaboration

### Phases 0–3 — Environment, Data Engineering, and Spark Processing

Phone implemented Phases 0–3, including environment setup, GitHub integration, data ingestion, raw schema auditing, cleaning, validation, feature engineering, geographic enrichment, Spark broadcast joins, zone-hour demand aggregation, Spark window transformations, and analytical dataset validation.

Joey completed peer reviews of the implementation and accepted the Phase 3 analytical dataset handoff.

These phases established the validated data-processing foundation used by subsequent analysis and machine-learning components.

### Phase 4 — Exploratory Data Analysis and Travel-Time Analysis

Joey was the primary implementation owner for Phase 4, including:

- Exploratory data analysis of NYC Yellow Taxi pickup patterns.
- Trip-duration and travel-time analysis.
- Temporal and spatial analytical summaries.
- Visualizations of demand and travel-time characteristics.
- Phase 4 analytical implementation and outputs.

Phone independently reproduced and reviewed the Phase 4 work, including numerical validation, generated figure inspection, and consistency checks against the validated Phase 3 analytical datasets.

Phase 4 implementation and independent review were completed.

## Phase 5 Collaboration Status

**Phase:** Machine Learning

**Primary implementation owner:** Phone

**Independent reviewer:** Joey — pending

### Phone's Contributions

Phone implemented and executed the Phase 5 machine-learning pipeline using the validated 2023–2025 NYC Yellow Taxi analytical datasets.

The completed implementation and experimental work includes:

- Implemented Spark MLlib K-Means clustering for NYC taxi zones.
- Constructed zone-level demand and travel-time feature profiles.
- Standardized clustering features and evaluated K values from 2 through 6 using silhouette score.
- Produced and examined cluster assignments and cluster-level summary statistics.
- Implemented the historical-average hourly pickup demand baseline.
- Implemented Linear Regression and Random Forest Regression for hourly pickup demand prediction.
- Implemented chronological training, validation, final refit, and test workflows.
- Applied model-feature safeguards to exclude the current-hour-inclusive `trailing_24h_mean` from demand prediction.
- Added automated tests covering Phase 5 data preparation and modeling logic.
- Executed clustering and demand-model experiments on the complete analytical evaluation datasets.
- Compared deterministic 5% and 10% Random Forest training samples.
- Retained the 5% Random Forest configuration for final reporting based on validation performance and computational cost.
- Evaluated the historical baseline, Linear Regression, and Random Forest using MAE and RMSE.
- Verified saved clustering assignments, numerical evaluation results, and the presence of model artifact directories.
- Prepared Phase 5 methodology, findings, experiment records, modeling decisions, and reproducibility documentation.

The Phase 5 experiments identified K = 3 as the highest-silhouette clustering candidate among K = 2 through 6.

The historical-average baseline achieved the lowest validation MAE and was retained as the validation-selected demand prediction method.

These results were obtained through actual project execution rather than estimated or assumed outcomes.

### Joey's Independent Review Responsibilities

Joey will independently review the Phase 5 implementation and evaluation.

The review will cover:

- The K-Means implementation and zone-level feature definitions.
- Clustering feature standardization, silhouette scores, cluster sizes, and interpretation.
- The hourly demand-prediction target and input features.
- The chronological training, validation, refit, and test boundaries.
- Data-leakage safeguards and the rolling one-hour-ahead prediction assumption.
- Historical-average baseline implementation and evaluation.
- Linear Regression and Random Forest implementation and evaluation.
- The deterministic Random Forest training-sample strategy.
- Model-selection decisions and the distinction between validation and held-out test performance.
- Saved evaluation outputs, reproducibility instructions, and documented limitations.
- Consistency between the source code, experiment logs, findings, and README.

Joey's review will be recorded only after the work has been performed.

Any issues identified during the review will be documented, corrected, and revalidated before final Phase 5 acceptance.

### Phase 5 Acceptance and Integration

Phase 5 has completed implementation and full-data experiment execution.

Final milestone acceptance requires:

- Final documentation to match the implemented code and recorded results.
- Successful final automated test execution.
- Verification of saved model artifacts and analytical outputs.
- Joey's documented independent technical review.
- Resolution of any review findings.
- Integration of the verified Phase 5 work into the shared GitHub `main` branch.

**Phase 5 handoff status:** Pending final independent review and GitHub integration.

## Phase 6 — Spark Structured Streaming

**Primary implementation owner:** Joey

**Independent validation reviewer:** Phone

Joey implemented a historical Yellow Taxi pickup replay using 24 hourly Parquet files from January 15, 2024. The producer publishes files incrementally, and Spark Structured Streaming aggregates pickup counts by zone and one-hour event-time window.

Phone independently reproduced the demonstration on November 26–27, 2026. The first and restart verifications both passed, matching the Phase 3 batch reference exactly:

- 24 hourly replay files.
- 2,236 nonzero zone-hour observations.
- 77,033 recorded pickups.
- Successful batch-versus-stream comparison.
- Successful checkpoint restart.
- Unchanged saved output checksum after restart.
- 18 existing automated tests passed.

The demonstration uses historical data rather than a real live NYC taxi feed. It is a bounded simulation using Spark Structured Streaming complete output mode.

Technical verification: PASSED.

Final documentation and GitHub acceptance: tracked through the Phase 6 acceptance PR.

## Shared Understanding and Accountability

Although the team has assigned different primary implementation responsibilities, both members are responsible for understanding and explaining the entire project.

This includes:

- The research problem, dataset, and project scope.
- Data ingestion, storage, cleaning, validation, and transformations.
- Spark processing architecture and performance considerations.
- Exploratory data analysis and trip-duration analysis.
- K-Means clustering and supervised demand prediction.
- Model features, chronological evaluation, metrics, and limitations.
- Spark Structured Streaming architecture and validation.
- Final integration, documentation, presentation, and project conclusions.

Each member will independently review the other's major deliverables before final project submission.

The contribution record will be updated as additional phases, technical reviews, integrations, and presentation activities are completed.

## Current Project Status

- **Phases 0–3:** Implemented, validated, and peer-reviewed.
- **Phase 4:** Implemented by Joey and independently verified by Phone.
- **Phase 5:** Machine-learning implementation and full-data evaluation completed by Phone; final review and GitHub completed.
- **Phase 6:** Implemented by Joey; independently reproduced and technically validated by Phone on November 27, 2026. Final repository acceptance documentation in progress.
- **Phase 7 and later:** Dashboard integration, final documentation, presentations, and submission validation remain pending.

**Next team milestone:** Complete Phase 5 acceptance and coordinate the Phase 6 implementation handoff.