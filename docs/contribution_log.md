# COMP 644 Contribution Log

**Project:** NYC Taxi Demand & Travel-Time Analysis  
**Team members:** Phone Pyae Zaw and Joey Soliman

## Purpose

This log records actual project implementation, testing, validation, review, and integration contributions.

The implementation owner is responsible for completing and validating the assigned technical work. The auditor independently reviews the implementation, supporting evidence, technical correctness, and reproducibility.

**Important:** An assigned audit is not considered completed until the auditor performs the review and its outcome is recorded.

## Phase 0 — Environment Setup, Repository, and Project Foundation

**Implementation owner:** Phone  
**Assigned auditor:** Joey  
**Implementation status:** Completed on Phone's development environment  
**Peer audit status:** Pending

| Date | Task | Owner | Contribution | Status | Evidence |
|---|---|---|---|---|---|
| 2026-09-30 | Development environment setup | Phone | Set up the COMP 644 project in Ubuntu through WSL and installed the required development tools, including Java 17, Python 3.11, uv, Git, and PySpark 4.2.0 | Verified locally | Project Doing environment setup records; pyproject.toml; uv.lock |
| 2026-09-30 | Python and Spark environment validation | Phone | Verified the Python environment, Java installation, and PySpark availability | Passed | Environment version commands in Project Doing |
| 2026-09-30 | Spark execution smoke test | Phone | Created and executed a local Spark DataFrame test to verify DataFrame creation, row counting, and grouped aggregation | Passed | scripts/00_smoke_test.py; recorded SMOKE TEST PASSED output |
| 2026-09-30 | Project structure initialization | Phone | Created the project directory structure for raw, reference, curated, analytical, and streaming data, Python modules, scripts, tests, documentation, dashboard, and generated outputs | Completed | Initial project tree; commit 132e58f |
| 2026-09-30 | Python dependency management | Phone | Configured the reproducible Python dependency environment using pyproject.toml, uv.lock, and the project Python version file | Completed | pyproject.toml; uv.lock; .python-version |
| 2026-09-30 | Git initialization | Phone | Initialized the Git repository, configured Git identity, created the main branch, established .gitignore rules, and committed the initial project structure | Completed | Commit 132e58f; .gitignore |
| 2026-09-30 | GitHub repository configuration | Phone | Connected the local repository to the GitHub remote and established the initial shared-code workflow | Completed locally | Git remote configuration; GitHub repository; initial push history |
| 2026-09-30 | Phase 0 environment and repository audit | Joey | Review environment configuration, dependency reproducibility, repository structure, GitHub access, and smoke-test execution | Completed | Joey's review notes; environment verification; GitHub evidence |

**Phase 0 audit note:** Phone's local environment is verified. Successful independent setup and repository access on Joey's machine must be recorded separately.

## Phase 1 — Data Acquisition, Ingestion, and Raw Schema Audit

**Implementation owner:** Phone  
**Assigned auditor:** Joey  
**Technical status:** Completed  
**Peer audit status:** Pending

| Date | Task | Owner | Contribution | Status | Evidence |
|---|---|---|---|---|---|
| 2026-09-30 | NYC TLC dataset acquisition | Phone | Implemented and executed the acquisition workflow for 36 monthly NYC TLC Yellow Taxi Parquet files covering January 2023 through December 2025 | Completed | scripts/download_tlc_data.sh; data/raw/yellow/; Project Doing |
| 2026-09-30 | Reference data acquisition | Phone | Acquired the TLC Taxi Zone lookup and geographic reference files needed for later validation and spatial enrichment | Completed | data/reference/taxi_zone_lookup.csv; data/reference/taxi_zones.zip; acquisition script |
| 2026-09-30 | Raw dataset size and completeness verification | Phone | Verified the presence of 36 monthly source files and measured the raw Yellow Taxi dataset size at 2,158,718,630 bytes | Passed | docs/data_manifest.csv; raw-file inventory; Project Doing |
| 2026-09-30 | Spark raw-data inspection | Phone | Implemented a Spark audit to inspect all monthly files and record row counts, column counts, schemas, source paths, file sizes, and schema signatures | Passed | scripts/01_inspect_raw_data.py; docs/data_manifest.csv |
| 2026-09-30 | Raw schema variation analysis | Phone | Identified three raw schema variants, including January 2023 type/name differences and the additional 2025 cbd_congestion_fee field | Completed | docs/schema_audit.md; docs/data_dictionary.md |
| 2026-09-30 | Taxi Zone reference audit | Phone | Inspected the lookup dataset and recorded 265 lookup rows and four columns | Passed | docs/schema_audit.md; scripts/01_inspect_raw_data.py |
| 2026-09-30 | Raw-data manifest and schema documentation | Phone | Generated the 36-file manifest, documented schema differences, and updated the project data dictionary | Completed | docs/data_manifest.csv; docs/schema_audit.md; docs/data_dictionary.md |
| 2026-09-30 | Phase 1 GitHub integration | Phone | Committed the ingestion and raw-schema audit implementation, pushed the feature branch, and integrated it into main through pull request #1 | Merged | Commit 018c058; merge commit 938a597; PR #1 |
| 2026-09-30 | Phase 1 acquisition and schema audit | Joey | Independently verify file completeness, raw-data volume, schema variants, manifest consistency, reference data, and acquisition reproducibility | Completed | Joey's audit notes; manifest review; GitHub review record |

**Phase 1 technical results:**

- Monthly Yellow Taxi files: 36
- Raw trip records: 128,202,548
- Raw dataset size: 2,158,718,630 bytes
- Distinct raw schema variants: 3
- TLC Taxi Zone lookup rows: 265

These measurements are from the recorded Phase 1 Spark audit.

## Phase 2 — Data Cleaning, Quality Validation, and Curated Storage

**Implementation owner:** Phone  
**Assigned auditor:** Joey  
**Technical status:** Completed and independently validated by the implementation owner  
**Peer audit status:** Completed

| Date | Task | Owner | Contribution | Status | Evidence |
|---|---|---|---|---|---|
| 2026-09-30 | Canonical schema implementation | Phone | Implemented PySpark schema standardization across the three raw schema variants, including timestamp types, numeric fields, airport_fee naming, and nullable 2025 congestion-fee fields | Validated | src/nyc_taxi/validation.py; tests/test_validation.py |
| 2026-09-30 | Source provenance tracking | Phone | Retained source_year, source_month, and source_file to preserve the origin of curated trip records | Validated | src/nyc_taxi/validation.py; docs/cleaning_decisions.md |
| 2026-09-30 | Data-quality rule implementation | Phone | Implemented quality checks for missing and out-of-period timestamps, source-month mismatch, nonpositive duration, invalid or missing distance, and invalid Taxi Zone identifiers | Validated | src/nyc_taxi/validation.py; docs/phase2_quality_profile.csv |
| 2026-09-30 | Demand eligibility design | Phone | Implemented is_demand_eligible to retain valid recorded pickups for demand analysis | Validated | src/nyc_taxi/validation.py; tests/test_validation.py |
| 2026-09-30 | Travel-time eligibility design | Phone | Implemented is_travel_eligible to distinguish records suitable for duration and speed analysis from those suitable only for pickup-demand analysis | Validated | src/nyc_taxi/validation.py; docs/cleaning_decisions.md |
| 2026-09-30 | Exact duplicate detection and removal | Phone | Implemented exact deduplication using the canonical source fields and source_file; the complete run identified and removed seven exact duplicate records | Passed | src/nyc_taxi/validation.py; docs/phase2_monthly_counts.csv |
| 2026-09-30 | Memory-aware Spark processing | Phone | Revised the processing strategy from a large combined deduplication operation to month-by-month cleaning and writing after encountering local Spark memory pressure | Implemented and verified | scripts/02_build_curated.py; docs/decision_log.md; Project Doing |
| 2026-09-30 | Phase 2 automated testing | Phone | Implemented and executed five validation tests covering schema standardization, quality rules, deduplication, and eligibility behavior | Passed | tests/test_validation.py; recorded pytest output |
| 2026-09-30 | Representative schema-coverage run | Phone | Tested the cleaning pipeline using January 2023, February 2023, and January 2025 source months to cover all three schema variants | Passed | Phase 2 sample output; docs/experiment_log.md |
| 2026-09-30 | Complete curated Parquet build | Phone | Processed all 36 months and wrote 128,202,541 curated trip records into source-year/source-month-partitioned Parquet | Passed | scripts/02_build_curated.py; data/curated/trips/; docs/phase2_monthly_counts.csv |
| 2026-09-30 | Full quality profiling | Phone | Produced and recorded quality-flag counts, missingness, eligibility totals, and before/after deduplication counts across the complete curated dataset | Passed | docs/phase2_quality_profile.csv; docs/phase2_monthly_counts.csv |
| 2026-09-30 | Independent persisted-data read-back | Phone | Performed a separate Spark read-back to reconcile curated row counts, eligibility totals, quality-issue counts, and all 36 monthly partitions | Passed | Project Doing independent audit output; docs/experiment_log.md |
| 2026-09-30 | Phase 2 technical documentation | Phone | Documented cleaning rules, retained-quality-flag policy, exact deduplication, eligibility definitions, schema handling, and Parquet partitioning | Completed | docs/cleaning_decisions.md; docs/data_dictionary.md; docs/decision_log.md |
| 2026-09-30 | Phase 2 GitHub integration | Phone | Committed the cleaning pipeline and validation work, pushed the feature branch, and integrated it into main through pull request #2 | Merged | Commit 3b0832f; merge commit dad1bb7; PR #2 |
| 2026-09-30 | Phase 2 cleaning and curated-data audit | Joey | Review schema harmonization, exact deduplication, eligibility logic, test coverage, quality reports, curated Parquet row counts, and the month-by-month processing strategy | Done | Joey's audit notes; test results; Phase 2 report review; GitHub review record |

**Phase 2 technical results:**

- Raw/input rows: 128,202,548
- Curated rows: 128,202,541
- Exact duplicates removed: 7
- Demand-eligible rows: 128,202,394
- Travel-time-eligible rows: 124,713,271
- Records with at least one quality issue: 3,490,395
- Curated source-month partitions: 36

These figures were generated by the Phase 2 processing workflow and reconciled through a separate Spark read-back.

## Phase 3 — Feature Engineering and Distributed Spark Transformations

**Implementation owner:** Phone  
**Assigned auditor:** Joey  
**Technical status:** Full build and independent audit passed  
**Peer audit status:** Pending

| Date | Task | Owner | Contribution | Status | Evidence |
|---|---|---|---|---|---|
| 2026-10-13 | Phase 3 feature-engineering validation | Phone | Implemented and tested temporal features, travel duration, and average speed | Validated | src/nyc_taxi/features.py; tests/test_features.py |
| 2026-10-13 | Geographic-enrichment validation | Phone | Implemented pickup/drop-off Taxi Zone broadcast joins and inspected the Spark join plan | Validated | src/nyc_taxi/geography.py; tests/test_geography.py |
| 2026-10-13 | Hourly demand transformations | Phone | Implemented eligible pickup aggregation, complete zero-filled grid, and chronological windows | Validated | src/nyc_taxi/aggregation.py; tests/test_aggregation.py |
| 2026-10-13 | Source-month boundary verification | Phone | Added regression test and merged-count validation to preserve cross-source-month pickup counts | Passed | tests/test_aggregation.py; scripts/03_build_aggregates.py |
| 2026-10-13 | Sample integration | Phone | Rebuilt January source-month sample and verified 10 February carryover pickups | Passed | docs/phase3_summary_sample.csv; local sample log |
| 2026-10-13 | Full analytical pipeline | Phone | Processed 36 source months and generated both complete analytical Parquet datasets | Passed | docs/phase3_summary.csv; local full-run log |
| 2026-10-13 | Independent data audit | Phone | Reconciled all source-month counts, validated persisted schemas, geography, hourly counts, duplicate keys, and one month-boundary lag | Passed | scripts/03_audit_analytical.py; local audit log |
| 2026-10-14 | Complete calendar coverage audit | Phone | Independently verified the 36 calendar-month partitions and confirmed that each of the 265 zones contains 26,304 nominal hourly observations | Passed | outputs/logs/phase3_calendar_audit.log; Project Doing |
| TBD | Phase 3 peer audit | Joey | Review Phase 3 transformations, documentation, analytical data contract, and validation evidence | Pending | GitHub pull request; Joey's written audit notes |
| TBD | Phase 4 dataset acceptance | Joey | Verify access to complete analytical Parquet and confirm schemas, dataset grains, and eligibility definitions | Pending | Handoff document; transfer and data-acceptance record |

**Phase 3 technical results:**

- Trip-feature rows: 128,202,541
- Demand-eligible pickups: 128,202,394
- Travel-time-eligible trips: 124,713,271
- Zone-hour observations: 6,970,560
- Zero-pickup zone-hours: 3,591,988
- Lookup zones: 265
- Calendar months: 36
- Nominal hourly observations per zone: 26,304
- Combined automated test suite: 14 passed

## Review and Sign-off Record

| Phase | Implementation Owner | Assigned Auditor | Audit Status | Review Date | Evidence / Findings |
|---|---|---|---|---|---|
| Phase 0 | Phone | Joey | Pending | TBD | Independent environment and repository review pending |
| Phase 1 | Phone | Joey | Pending | TBD | Acquisition, manifest, and raw schema review pending |
| Phase 2 | Phone | Joey | Pending | TBD | Cleaning, eligibility, curated data, and validation review pending |
| Phase 3 | Phone | Joey | Pending | TBD | Analytical transformation and Parquet output review pending |
| Phase 4 | Joey | Phone | Not started | TBD | Future EDA and travel-time review |

## Contribution Integrity Notes

1. Implementation ownership and independent auditing are separate responsibilities.
2. Running one's own validation does not count as a completed peer audit by the other member.
3. Planned work is marked Pending until performed.
4. Commit history, source files, test results, generated reports, and recorded reviews provide supporting evidence.
5. Both team members must understand the full system even when milestone implementations have different owners.
6. The log will be updated when additional work, reviews, corrections, or integration activities are completed.