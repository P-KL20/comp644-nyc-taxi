# NYC Taxi Demand & Travel-Time Analysis

COMP 644 – Big Data

## Team Members

- Phone Pyae Zaw
- Joey Soliman

## Problem

Taxi pickup activity and trip travel times vary across time and location in New York City.

This project uses large-scale NYC Yellow Taxi trip records to analyze temporal and spatial patterns in observed taxi pickup activity and trip duration.

## Research Question

How do time and pickup location relate to observed Yellow Taxi pickup demand and trip duration in New York City?

## Project Scope

- Primary dataset: NYC TLC Yellow Taxi trip records
- Project period: 2023–2025
- Supporting data: NYC TLC Taxi Zone lookup/geographic data
- Batch processing: PySpark / Spark SQL
- Storage: Parquet
- Streaming: Spark Structured Streaming simulation
- Machine learning:
  - K-Means clustering
  - historical demand baseline
  - Linear Regression
  - Random Forest Regression
- Visualization: static analytical figures and a lightweight dashboard
- Weather enrichment: optional/future work after the core pipeline is complete

The project uses the term **demand** operationally to mean observed recorded Yellow Taxi pickups rather than total latent or unmet transportation demand.

## Architecture

The current high-level architecture is:

```text
NYC TLC Yellow Taxi Parquet
        ↓
Raw / Landing Storage
        ↓
PySpark Batch Ingestion
        ↓
Schema Validation
        ↓
Data Quality Validation
        ↓
Cleaning / Standardization
        ↓
Partitioned Curated Parquet
        ↓
Feature Engineering
        ↓
Taxi Zone Enrichment
        ↓
Analytical Datasets
        ↓
EDA / Travel-Time Analysis / Machine Learning
```

Phase 6 uses Spark Structured Streaming to simulate arriving taxi pickups by publishing a historical subset incrementally.

The final architecture diagram will be added after the major analytical, modeling, and streaming components are implemented and verified.

## Dataset

Primary dataset:

> NYC Taxi & Limousine Commission (TLC) Yellow Taxi Trip Records

Project period:

```text
January 2023 through December 2025
```

Raw format:

```text
Monthly Parquet
```

Raw file count:

```text
36
```

Supporting reference data:

- NYC TLC Taxi Zone lookup CSV
- NYC TLC Taxi Zone geographic shapefile

Raw-data grain:

> One row represents one recorded Yellow Taxi trip.

Phase 1 found three raw schema variants:

1. January 2023
2. February 2023 through December 2024
3. January 2025 through December 2025

Important schema differences included:

- January 2023 contains several numeric fields with different raw Spark types from later files.
- January 2023 uses `airport_fee`, while later raw schemas use `Airport_fee`.
- 2025 contains the additional `cbd_congestion_fee` field.

Phase 2 now standardizes these differences into one canonical curated schema while preserving the original raw files unchanged.

Detailed schema information is documented in:

```text
docs/schema_audit.md
docs/data_dictionary.md
```

## Data Volume

Phase 1 verified the following raw-data inventory:

- Yellow Taxi monthly files: 36
- Raw period: January 2023 through December 2025
- Raw size: 2,158,718,630 bytes
- Human-readable raw size: approximately 2.1 GB
- Raw trip rows: 128,202,548
- Distinct raw schema variants: 3
- Taxi Zone lookup rows: 265
- Taxi Zone lookup columns: 4

Raw Yellow Taxi column counts:

- January 2023: 19 columns
- February 2023 through December 2024: 19 columns
- January 2025 through December 2025: 20 columns

Although the 2023-2024 files each contain 19 columns, January 2023 differs from the later 19-column files in several raw data types and the capitalization of the airport-fee field.

Phase 2 verified:

- rows before exact deduplication: 128,202,548
- curated rows after exact deduplication: 128,202,541
- exact duplicates removed: 7
- demand-eligible rows: 128,202,394
- travel-time-eligible rows: 124,713,271
- rows containing at least one tracked quality issue: 3,490,395
- curated year/month partitions: 36

These values were produced by the actual project pipeline rather than estimated in advance.

## Project Structure

```text
comp644-nyc-taxi/
├── README.md
├── pyproject.toml
├── uv.lock
├── .python-version
├── .gitignore
│
├── data/
│   ├── raw/
│   │   └── yellow/
│   │       ├── 2023/
│   │       ├── 2024/
│   │       └── 2025/
│   ├── reference/
│   ├── curated/
│   │   └── trips/
│   ├── analytical/
│   └── streaming/
│       ├── staging/
│       ├── input/
│       ├── output/
│       └── checkpoint/
│
├── src/
│   └── nyc_taxi/
│       ├── __init__.py
│       ├── config.py
│       ├── spark.py
│       ├── ingestion.py
│       ├── validation.py
│       ├── features.py
│       ├── geography.py
│       ├── aggregation.py
│       ├── travel_analysis.py
│       ├── clustering.py
│       ├── demand_model.py
│       └── streaming.py
│
├── scripts/
│   ├── download_tlc_data.sh
│   ├── 00_smoke_test.py
│   ├── 01_inspect_raw_data.py
│   ├── 02_build_curated.py
│   ├── 03_build_aggregates.py
|   ├── 03_audit_analytical.py
│   ├── 04_run_eda.py
│   ├── 05_run_clustering.py
│   ├── 06_run_demand_models.py
│   ├── 07_prepare_stream_data.py
│   ├── 08_stream_producer.py
│   └── 09_run_streaming.py
│
├── dashboard/
│   └── app.py
│
├── tests/
│   ├── test_features.py
│   ├── test_validation.py
│   ├── test_aggregation.py
│   └── test_model_data.py
│
├── outputs/
│   ├── figures/
│   ├── tables/
│   ├── models/
│   └── logs/
│
└── docs/
    ├── data_manifest.csv
    ├── data_dictionary.md
    ├── schema_audit.md
    ├── cleaning_decisions.md
    ├── phase2_quality_profile.csv
    ├── phase2_monthly_counts.csv
    ├── phase3_analytical_design.md
    ├── phase3_to_phase4_handoff.md
    ├── experiment_log.md
    ├── decision_log.md
    ├── peer_contribution_summary.md
    └── references.md
```

Placeholder files for later phases should not be interpreted as implemented functionality.

## Environment Requirements

Current development environment:

- WSL 2
- Ubuntu 24.04 LTS
- Java 17
- Python 3.11
- uv
- Apache Spark / PySpark 4.2.0
- Git

## Setup

### 1. Clone the Repository

```bash
git clone https://github.com/P-KL20/comp644-nyc-taxi.git
cd comp644-nyc-taxi
```

### 2. Synchronize Python Dependencies

```bash
uv sync
```

### 3. Verify Java

```bash
java -version
```

### 4. Verify Python

```bash
uv run python --version
```

### 5. Verify PySpark

```bash
uv run python -c "import pyspark; print(pyspark.__version__)"
```

### 6. Run the Spark Smoke Test

```bash
uv run python scripts/00_smoke_test.py
```

A successful smoke test confirms that Java, Python, PySpark, and local Spark DataFrame execution are functioning.

## Data Acquisition

The project uses a reproducible download script for all 36 monthly NYC TLC Yellow Taxi Parquet files covering 2023-2025 and the supporting Taxi Zone reference data.

From the repository root:

```bash
chmod +x scripts/download_tlc_data.sh
./scripts/download_tlc_data.sh
```

The script uses the official NYC TLC source locations by default.

Optional source overrides are available through:

```text
TLC_TRIP_BASE
TLC_LOOKUP_URL
TLC_ZONES_URL
```

Existing non-empty source files are not unnecessarily downloaded again.

The raw Yellow Taxi files are stored under:

```text
data/raw/yellow/2023/
data/raw/yellow/2024/
data/raw/yellow/2025/
```

Taxi Zone reference data is stored under:

```text
data/reference/
```

Raw, reference, curated, analytical, streaming, and other generated datasets are stored locally and excluded from Git where appropriate.

## Phase 1 Raw Audit

Run:

```bash
uv run python scripts/01_inspect_raw_data.py
```

The Phase 1 audit:

- verifies that exactly 36 Yellow Taxi Parquet files exist,
- reads every monthly file using Spark,
- records monthly row counts,
- records monthly column counts,
- records raw Spark schemas,
- detects raw schema variants,
- records file sizes,
- audits the Taxi Zone lookup,
- generates `docs/data_manifest.csv`,
- generates `docs/schema_audit.md`.

Verified Phase 1 summary:

```text
Files audited: 36
Total raw size (bytes): 2158718630
Total raw rows: 128202548
Schema variants: 3
Taxi Zone lookup rows: 265
```

Phase 1 does not alter the raw files.

## Batch Pipeline

The project batch pipeline is:

```text
NYC TLC Yellow Taxi Parquet
        ↓
Raw / Landing Storage
        ↓
PySpark Batch Ingestion
        ↓
Schema Validation
        ↓
Data Quality Validation
        ↓
Cleaning / Standardization
        ↓
Partitioned Curated Parquet
        ↓
Feature Engineering
        ↓
Taxi Zone Enrichment
        ↓
Analytical Datasets
        ↓
EDA / Travel-Time Analysis / Machine Learning
```

Current implementation status:

```text
Phase 1: raw acquisition and schema audit       COMPLETE
Phase 2: cleaning and validation                COMPLETE
Phase 3: analytical transformations             BUILT AND AUDITED
Phase 4: EDA and travel-time analysis           COMPLETE AND INDEPENDENTLY VERIFIED
Phase 5: Machine Learning                       IMPLEMENTED AND VALIDATED
Phase 6: Structured Streaming                   IMPLEMENTED AND INDEPENDENTLY VERIFIED
Phase 7+: dashboard and final integration       PENDING
```

Phase 2 converts all 36 source files into a canonical quality-annotated trip-level curated layer.

## Storage Design

Raw TLC files are preserved unchanged for reproducibility.

The project uses separate storage layers:

```text
Raw data
    ↓
Curated data
    ↓
Analytical / model-ready data
```

### Raw Layer

Original NYC TLC monthly Parquet files:

```text
data/raw/yellow/
```

### Curated Layer

Phase 2 curated Parquet:

```text
data/curated/trips/
```

The curated layer is partitioned by:

```text
source_year
source_month
```

These are source-provenance partitions rather than replacements for timestamp-derived analytical features.

The curated layer contains:

- standardized source fields,
- source provenance,
- validation-only trip duration,
- explicit quality flags,
- quality-issue counts,
- demand eligibility,
- travel-time eligibility.

### Analytical Layer

Phase 3 has generated two complete analytical
Parquet datasets.

**Trip features**

Path: `data/analytical/trip_features/`

Grain: One curated Yellow Taxi trip per row.

Storage partitions:
- `source_year`
- `source_month`

Contains temporal features, validated duration and
speed, geographic labels, eligibility indicators,
and selected quality flags.

**Zone-hour demand**

Path: `data/analytical/zone_hour_demand/`

Grain: One Taxi Zone and nominal calendar-hour label.

Storage partitions:
- `pickup_year`
- `pickup_month`

Contains eligible pickup counts, explicitly
zero-filled hours, calendar attributes,
and chronological demand-window statistics.

These datasets are validated against
the Phase 2 curated data.

Full Phase 3 validation results are recorded in:

- `docs/phase3_summary.csv`
- `docs/phase3_analytical_design.md`

Phase 5 constructs zone-level features from the validated analytical datasets for K-Means clustering. The implementation and results are documented in docs/phase5_findings.md.

## Spark Transformations

Phase 2 implements the first substantive Spark transformation stage.

Completed Phase 2 operations include:

- canonical schema harmonization across all 36 monthly files,
- numeric type standardization,
- normalization of `airport_fee` / `Airport_fee`,
- nullable canonical handling of the 2025-only `cbd_congestion_fee`,
- timestamp and project-period validation,
- source-month consistency validation,
- trip-duration validation,
- trip-distance validation,
- Taxi Zone ID validation,
- explicit row-level quality flags,
- separate demand and travel-time eligibility indicators,
- exact within-source duplicate removal,
- before/after data-quality profiling,
- month-by-month deduplication and curated writes to control local shuffle/memory pressure,
- partitioned Parquet output,
- read-back verification of the completed curated dataset.

The duplicate key includes `source_file`, so exact duplicate removal can be performed independently within each monthly source file without changing the project's duplicate definition.

Detailed Phase 2 rules and evidence are stored in:

```text
docs/cleaning_decisions.md
docs/phase2_quality_profile.csv
docs/phase2_monthly_counts.csv
```

Phase 3 implements and validates:

- temporal feature engineering,
- valid trip duration and average speed,
- pickup/drop-off Taxi Zone enrichment,
- explicit Spark broadcast joins,
- pickup-zone and calendar-hour aggregation,
- source-month boundary count reconciliation,
- zero-filled nominal zone-hour intervals,
- lag and rolling-average Spark window operations,
- partitioned analytical Parquet output,
- full-data and independent read-back validation.

The October 13, 2026 run successfully
processed all 36 source months.

The geographic broadcast join and
chronological Spark window calculations are
the project's two explicitly documented
non-trivial Phase 3 transformations.

## Phase 2 Quality and Eligibility Design

Phase 2 intentionally does not discard every row that contains a potential quality problem.

Instead, the curated layer contains explicit quality metadata.

Demand eligibility requires:

- a pickup timestamp within the project period,
- a valid TLC pickup LocationID.

Travel-time eligibility additionally requires:

- a drop-off timestamp,
- positive trip duration,
- positive trip distance,
- valid TLC drop-off LocationID.

This design preserves records that remain useful for observed-demand analysis even when they are unsuitable for travel-time analysis.

Positive extreme duration and distance values are retained for Phase 4 EDA rather than being removed using arbitrary pre-EDA thresholds.

## Streaming Simulation

Phase 6 replays historical Yellow Taxi trips through Spark Structured Streaming. It uses January 15, 2024 from the local Phase 3 `data/analytical/trip_features/` Parquet. Preparation selects `is_demand_eligible` trips and keeps `tpep_pickup_datetime` (NYC local `TIMESTAMP_NTZ`) and `PULocationID` (`BIGINT`). The replay uses real historical pickups to simulate a live feed.

Run from the repository root in the project’s Ubuntu/WSL environment after `uv sync`. Both local Phase 3 analytical datasets are required for the full demo, including verification.

1. Prepare one Parquet file for each pickup hour.

   ```bash
   uv run python scripts/07_prepare_stream_data.py
   ```

2. Start the streaming consumer in one terminal.

   ```bash
   uv run python scripts/09_run_streaming.py
   ```

3. In a second terminal, publish one file at a time in pickup-hour order.

   ```bash
   uv run python scripts/08_stream_producer.py --delay 3
   ```

   The producer copies into a hidden temporary file in the inbox and renames it when the copy is complete. Run one producer and one consumer per run directory. The producer skips identical files on restart.

4. Once the producer finishes, stop the consumer with Ctrl+C. Drain any remaining files and check the saved output against the Phase 3 `zone_hour_demand` Parquet with the following command.

   ```bash
   uv run python scripts/09_run_streaming.py --drain --verify-day 2024-01-15
   ```

   The expected result is **77,033 pickups across 2,236 nonzero zone-hours**. Verification compares each zone-hour and checks for missing, extra, or duplicate rows. Run the same command again to demonstrate restart. The counts should match again with no new batch snapshots.

Spark processes at most one file per micro-batch and assigns each record to a one-hour window using its pickup timestamp. Complete output mode saves the full aggregate after every processed batch, including the last hour. The snapshot at `data/streaming/demo/pickup_counts.parquet` contains `window_start`, `window_end`, `PULocationID`, and `pickup_count`. The checkpoint in the same run directory tracks read progress and aggregation state. This mode keeps all observed zone-hours in state and fits the bounded replay demo.

Keep the inbox, checkpoint, and snapshot together to resume. To replay again from the beginning, pass the same new `--run-dir data/streaming/demo-2` to the producer and each consumer command. The prepared files can be reused. To prepare another date, pass `--day` and a new `--prepared` path to the preparation script and use the same prepared path in the producer. Generated files stay under the ignored `data/streaming/` directory.

### Phase 6 Independent Verification

On November 27, 2026, Phone independently verified the Spark Structured Streaming implementation.

The replay processed 24 hourly historical Parquet files for January 15, 2024.

The saved streaming output matched Phase 3 batch demand: 77,033 pickups across 2,236 nonzero zone-hours.

Repeating the verification using the same checkpoint succeeded without modifying the saved snapshot. Both verification executions exited successfully.

See `docs/experiment_log.md` for the verification record.

The replay is a historical streaming simulation, not a direct live NYC TLC data feed.

## Machine Learning

Phase 5 implements K-Means taxi-zone clustering and hourly Yellow Taxi pickup demand prediction using Apache Spark MLlib.

The models use the validated Phase 3 analytical Parquet datasets covering January 2023 through December 2025.

### K-Means Clustering

**Clustering grain:** One TLC pickup zone.

The implementation creates one profile for each of the 265 taxi zones using:

- Mean hourly pickup count
- Standard deviation of hourly pickup count
- Weekend pickup share
- Evening pickup share
- Overnight pickup share
- Median travel-eligible trip duration

The six numerical features are standardized before K-Means clustering.

K values from 2 through 6 were evaluated using silhouette score and cluster interpretability.

**K = 3** achieved the highest evaluated silhouette score, approximately **0.7043**.

The selected clustering contains three groups with 212, 15, and 38 zones, respectively.

The clustering analysis is descriptive and uses the complete 2023–2025 period. Its full-period assignments are not used as predictors in the held-out 2025 demand evaluation.

### Hourly Demand Prediction

**Prediction grain:** One TLC pickup zone and one nominal calendar hour.

**Target:** `pickup_count`, representing observed demand-eligible Yellow Taxi pickups.

Three prediction methods are evaluated:

1. Historical-average baseline
2. Linear Regression
3. Random Forest Regression

The chronological evaluation uses the following periods:

| Split | Period | Zone-hour observations |
|---|---|---:|
| Training | January 2023–June 2024 | 3,478,920 |
| Validation | July–December 2024 | 1,170,240 |
| Final refit | January 2023–December 2024 | 4,649,160 |
| Final test | January–December 2025 | 2,321,400 |

The final refit includes the training and validation periods.

The evaluation assumes rolling one-hour-ahead availability of previously recorded pickup counts.

The target-inclusive `trailing_24h_mean` is excluded from model predictors to avoid directly leaking current-hour demand into predictions.

Model features include historical pickup counts, previous-24-hour demand statistics, a training-derived zone mean, and encoded calendar variables.

Random Forest uses a deterministic 5% training sample, 20 trees, and maximum depth 8 in the final reported experiment.

A separate 10% Random Forest training-sample experiment was also evaluated and preserved for comparison.

### Evaluation Results

The primary model-selection criterion is validation mean absolute error (MAE). Root mean squared error (RMSE) is reported as an additional diagnostic.

| Model | Validation MAE | Validation RMSE | Test MAE | Test RMSE |
|---|---:|---:|---:|---:|
| Historical baseline | **4.4464** | 15.5677 | 5.9711 | 17.8389 |
| Linear Regression | 5.1020 | **14.8556** | 5.9870 | **16.5698** |
| Random Forest (5%) | 4.7489 | 17.5756 | **5.6781** | 20.1146 |

The **historical-average baseline** is the validation-MAE-selected method.

Random Forest achieves the lowest 2025 test MAE, while Linear Regression achieves the lowest 2025 test RMSE.

These test results do not retroactively change the validation-based model-selection decision.

The models estimate observed Yellow Taxi pickup volume, not unmet or latent transportation demand.

The 2025 evaluation may be affected by changes in transportation patterns, but it does not establish a causal effect of congestion pricing.

### Reproducing Phase 5

Phase 5 runs in the project's WSL2 Ubuntu environment using Java 17, Python 3.11, uv, and PySpark 4.2.0.

From the repository root, synchronize dependencies:

```bash
uv sync --locked
```

Run the automated tests:

```bash
uv run pytest -q
```

Run K-Means clustering:

```bash
uv run python scripts/05_run_clustering.py
```

Run the demand-model evaluation with the final 5% Random Forest configuration:

```bash
uv run python scripts/06_run_demand_models.py --rf-percent 5
```

Both modeling scripts require the validated local Phase 3 Parquet datasets:

- `data/analytical/zone_hour_demand/`
- `data/analytical/trip_features/`

The scripts do not recreate the earlier raw, curated, or analytical datasets.

### Phase 5 Outputs

**Clustering results:**

- `docs/phase5_kmeans_scores.csv` — Silhouette scores for candidate K values.
- `docs/phase5_zone_clusters.csv` — Taxi-zone cluster assignments and profiles.
- `docs/phase5_cluster_summary.csv` — Cluster-level summary statistics.

**Demand-model results:**

- `docs/phase5_demand_metrics.csv` — Final validation and test evaluation metrics.
- `docs/phase5_demand_metrics_rf10_exploratory.csv` — Preserved 10% Random Forest experiment.

**Local model artifacts:**

Trained Spark model artifacts are stored under `outputs/models/`.

The `outputs/` directory is excluded from Git, so model files must be reproduced or transferred separately when needed.

**Local execution logs:**

Detailed Spark execution logs are stored under `outputs/logs/`, which is also excluded from Git.

### Phase 5 Documentation

Detailed methodology, results, decisions, and limitations are documented in:

- [Phase 5 Protocol](docs/phase5_protocol.md)
- [Phase 5 Findings](docs/phase5_findings.md)
- [Experiment Log](docs/experiment_log.md)
- [Decision Log](docs/decision_log.md)

Phase 5 modeling implementation and full-data evaluation have been completed. Final team review and GitHub integration are tracked separately before formal milestone acceptance.

## Visualization / Dashboard

TBD.

Planned candidate visualizations include:

- taxi demand by hour,
- day-of-week × hour demand heatmap,
- taxi-zone demand map,
- trip-duration distribution,
- travel-time patterns,
- taxi-zone cluster map,
- model-performance comparison,
- streaming simulation output.

Actual figures from EDA:

- outputs/figures/distance_duration_relationship.png
- outputs/figures/travel_distributions.png
- outputs/figures/weekday_weekend_hourly_pickups.png
- outputs/figures/hourly_citywide_pickups.png
- outputs/figures/pickup_geography.png
- outputs/figures/weekday_period_duration_by_distance.png
- outputs/figures/monthly_citywide_pickups.png
- outputs/figures/weekday_hour_pickups_heatmap.png

## Running the Project

The currently implemented workflow is:

```text
download_tlc_data.sh
        |
        v
01_inspect_raw_data.py
        |
        v
02_build_curated.py
        |
        v
03_build_aggregates.py
        |
        v
03_audit_analytical.py
        |
        +---------------------+----------------------+
        |                     |                      |
        v                     v                      v
04_run_eda.py       05_run_clustering.py   06_run_demand_models.py
```

### Automated Tests

The combined automated test suite contains 18 tests:

- Phase 2: 5 validation tests.
- Phase 3: 9 feature, geography, and aggregation tests.
- Phase 5: 4 model-data and clustering tests.

Latest recorded full-suite execution: November 19, 2026.

**Result: 18 passed in 17.89 seconds.**

The earlier October 13 run of 14 tests remains historical Phase 3 verification evidence.

### Phase 2 Representative Schema Validation

The Phase 2 sample mode processes one complete monthly file from each of the three raw schema variants:

```text
2023-01
2023-02
2025-01
```

Run:

```bash
PYSPARK_SUBMIT_ARGS="--driver-memory 4g pyspark-shell" \
uv run python scripts/02_build_curated.py --sample
```

Verified representative-run results:

```text
Rows before exact dedup: 9455947
Rows after exact dedup: 9455947
Exact duplicates removed: 0
Demand-eligible rows: 9455904
Travel-eligible rows: 9276269
Partitions verified: 3
```

### Phase 2 Full Curated Build

Run:

```bash
PYSPARK_SUBMIT_ARGS="--driver-memory 4g pyspark-shell" \
uv run python scripts/02_build_curated.py
```

Verified full-run results:

```text
Rows before exact dedup: 128202548
Rows after exact dedup: 128202541
Exact duplicates removed: 7
Demand-eligible rows: 128202394
Travel-eligible rows: 124713271
Partitions verified: 36
```

The 4 GiB driver-memory setting reflects the current local WSL development configuration and may be adjusted for another execution environment.

### Phase 3 Analytical Build

Prerequisite:
Complete validated Phase 2 curated Parquet data.

Automated regression tests:

```bash
uv run pytest -q
```

Verified October 13 result: 14 tests passed.

January 2023 source-month sample:

```bash
PYSPARK_SUBMIT_ARGS="--driver-memory 4g pyspark-shell" \
uv run python scripts/03_build_aggregates.py --sample
```

Full 36-month analytical build:

```bash
PYSPARK_SUBMIT_ARGS="--driver-memory 4g pyspark-shell" \
uv run python scripts/03_build_aggregates.py
```

Independent persisted-data audit:

```bash
PYSPARK_SUBMIT_ARGS="--driver-memory 4g pyspark-shell" \
uv run python scripts/03_audit_analytical.py
```

**Important:** The builder intentionally refuses
to overwrite an existing analytical output.

These commands are provided for reproducibility.
Do not rerun the full builder against existing
completed output directories without first
inspecting and deliberately planning a rebuild.

Verified full results:

- Trip-feature rows: 128,202,541
- Demand-eligible trips: 128,202,394
- Travel-time-eligible trips: 124,713,271
- Zone-hour rows: 6,970,560
- Hourly pickup total: 128,202,394
- Zero-pickup zone-hours: 3,591,988

Both the full pipeline and independent audit passed.

Final analytical data folders are excluded from Git
and must be reproduced or transferred separately.

### Phase 6 Streaming Workflow

```text
07_prepare_stream_data.py
        |
        v
08_stream_producer.py
        |
        v
09_run_streaming.py
```

See [Streaming Simulation](#streaming-simulation) for demo commands and the checkpoint restart procedure.

## Testing

Completed verification currently includes:

### Environment / Phase 0

- Java/Python/PySpark Spark smoke testing.

### Phase 1

- verification that all 36 Yellow Taxi files exist,
- verification of raw dataset size,
- detection of incomplete or zero-byte source files,
- Spark readability of every monthly Parquet file,
- monthly row-count verification,
- monthly column-count verification,
- raw schema comparison,
- Taxi Zone lookup inspection,
- reproducible Phase 1 manifest generation,
- reproducible schema-audit generation.

### Phase 2

- five automated validation tests,
- canonicalization of all three observed raw schema variants,
- January 2023 airport-fee field-name harmonization,
- nullable handling of the 2025-only CBD congestion-fee field,
- project-period validation,
- source-month validation,
- duration validation,
- distance validation,
- Taxi Zone ID validation,
- exact duplicate handling,
- representative three-schema sample validation,
- full manifest input-row verification,
- full curated Parquet generation,
- 36 year/month partition verification,
- independent curated Parquet read-back,
- independent row-count verification,
- independent eligibility-count verification.

### Phase 3 automated tests cover

feature engineering, geographic enrichment, aggregation invariants, zero-hour representation, historical windows, and source-month boundaries.

### Phase 5 automated tests cover

chronological split boundaries, excluded target-inclusive predictors, training-derived zone statistics, the historical baseline, and synthetic K-Means behavior.

The complete automated suite passed 18 tests on November 19, 2026.

Phase 6 verification compares every saved zone-hour count with Phase 3 batch demand. The demo also checks that restarting from the same checkpoint leaves the saved snapshot unchanged.

## Results

Phase 4 EDA and Phase 5 machine-learning results are available. The Phase 6 streaming demo uses one day of eligible Yellow Taxi pickups and compares its output with the Phase 3 batch counts.

### Phase 1 Data-Engineering Results

Verified Phase 1 inventory:

- 36 monthly Yellow Taxi files,
- 2,158,718,630 raw bytes,
- 128,202,548 raw trip records,
- 3 raw schema variants,
- 265 Taxi Zone lookup records.

### Phase 2 Data-Engineering Results

Verified complete Phase 2 output:

- 128,202,548 rows before exact deduplication,
- 128,202,541 curated rows,
- 7 exact duplicate records removed,
- 128,202,394 demand-eligible rows,
- 124,713,271 travel-time-eligible rows,
- 3,490,395 rows containing at least one tracked quality issue,
- 36 curated source year/month partitions.

The seven exact duplicates were distributed across:

- 2023-11: 2
- 2024-02: 1
- 2024-07: 1
- 2024-10: 2
- 2025-07: 1

Important final Phase 2 quality counts include:

- missing pickup timestamps: 0,
- missing drop-off timestamps: 0,
- pickups outside the project period: 147,
- pickup/source-month mismatches: 1,364,
- nonpositive durations: 575,383,
- missing trip distances: 0,
- negative trip distances: 0,
- zero trip distances: 2,952,717,
- invalid pickup LocationIDs: 0,
- invalid drop-off LocationIDs: 0.

An independent Spark read-back of the written curated Parquet reproduced the final total row count, every monthly partition count, and the principal eligibility/quality totals.

These are pipeline and data-quality results, not substantive findings about NYC transportation behavior.

### Phase 3 Analytical Dataset Results

Verified October 13, 2026:

| Metric | Result |
|---|---:|
| Processed source months | 36 |
| Reference Taxi Zones | 265 |
| Enriched trip rows | 128,202,541 |
| Demand-eligible trips | 128,202,394 |
| Travel-time-eligible trips | 124,713,271 |
| Zone-hour rows | 6,970,560 |
| Total zone-hour pickups | 128,202,394 |
| Zero-pickup zone-hours | 3,591,988 |

The sum of zone-hour pickup counts equals the
number of demand-eligible curated trip records.

All 36 source-month feature counts reconcile to the Phase 2 report.

The independent Parquet audit verified required schemas, eligible geographic enrichment, the hourly timeline, duplicate-key absence, and a cross-month historical lag.

These are data-engineering validation results, not transportation-pattern findings.

Phase 4 findings are available in `docs/phase4_findings.md`.

## Limitations

Known limitations include:

- observed Yellow Taxi pickups are not equivalent to total latent transportation demand,
- the project analyzes Yellow Taxi records rather than all NYC transportation modes,
- geographic analysis is based on TLC Taxi Zones rather than road-level GPS trajectories,
- source data may contain incorrect, inconsistent, or extreme observations,
- raw schemas differ across the 2023-2025 period,
- January 2023 contains raw schema/type differences from later files,
- 2025 introduces the `cbd_congestion_fee` field,
- `cbd_congestion_fee` is a monetary charge and is not treated as a direct measurement of road congestion,
- 2025 may represent a different transportation environment from earlier years,
- a predictive relationship does not establish causality,
- Extremes were investigated during EDA and no new exclusions were adopted,
- quality flags may overlap and should not be added as though they represented distinct records.

Phase 4 and Phase 5 limitations are documented in their respective findings files. Additional streaming and integration limitations will be documented after those components are implemented and evaluated.

## Reproducibility

Dependencies are managed using:

- `uv`,
- `pyproject.toml`,
- `uv.lock`,
- `.python-version`.

Raw source files are preserved separately from curated and analytical outputs.

The reproducible Phase 1 evidence includes:

```text
docs/data_manifest.csv
docs/schema_audit.md
```

The reproducible Phase 2 evidence includes:

```text
docs/cleaning_decisions.md
docs/phase2_quality_profile.csv
docs/phase2_monthly_counts.csv
```

Phase 2 output is written under:

```text
data/curated/trips/
```

and can be independently reread with Spark.

The repository progressively records:

- environment requirements,
- source-data acquisition,
- source schemas,
- canonical schema decisions,
- cleaning and validation rules,
- storage organization,
- experiment configuration,
- actual outputs,
- tests,
- technical decisions,
- member contributions.

The goal is for both team members to understand, reproduce, and defend the complete system.

## Team Contributions

Phone implemented and validated Phases 0–3 and completed the Phase 5 machine-learning implementation and full-data experiments.

Joey implemented Phase 4 exploratory and travel-time analysis, which Phone independently reviewed.

Joey is assigned primary ownership of Phase 6 Structured Streaming and will independently review the Phase 5 machine-learning implementation.

Both members are expected to understand and defend the full system. Independent reviews and contribution evidence are maintained in `docs/peer_contribution_summary.md`.

The concise contribution summary is available in:

`docs/peer_contribution_summary.md`

GitHub commits and pull requests provide additional implementation evidence.

Peer reviews and future contributions will be recorded after they are actually completed.

## References

Project references are maintained in:

```text
docs/references.md
```

Current project references include official NYC TLC sources used for:

- Yellow Taxi Trip Records,
- Yellow Taxi data definitions,
- Taxi Zone lookup data,
- Taxi Zone geographic data.

Relevant Apache Spark/PySpark, MLlib, Structured Streaming, visualization, and other technical references will be added when those components are actually used.

Any external tutorial, post, or adapted code used during development must also be documented.
## Phase 4 EDA

Spark builds and validates the analytical datasets. Phase 4 uses DuckDB to query those Parquet outputs locally, pandas for small summaries, and matplotlib/seaborn for figures. See the [explanatory notebook](notebooks/phase4_eda.ipynb) and [findings summary](docs/phase4_findings.md).

### Windows EDA environment

Use Windows Python 3.12. From the repository root, create the local environment and install the EDA requirements:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-eda.txt
```

If the EDA environment already exists, reuse it. `requirements-eda.txt` pins direct EDA dependencies; it is not a full transitive lock. The Spark environment remains described by `pyproject.toml`, `uv.lock`, and `.python-version`; avoid synchronizing the Windows EDA environment with `uv sync`.

Place the separately supplied analytical Parquet directories under `data/analytical/trip_features/` and `data/analytical/zone_hour_demand/`, preserving their partition folders. Place the Taxi Zone lookup at `data/reference/taxi_zone_lookup.csv`.

### WSL2 independent EDA reproduction

The Phase 4 EDA runner was independently reproduced on November 13, 2026, using WSL Ubuntu and Python 3.12.

From the repository root:

    mkdir -p "$HOME/.venvs"
    uv venv --python 3.12 "$HOME/.venvs/comp644-eda"
    uv pip install --python "$HOME/.venvs/comp644-eda/bin/python" -r requirements-eda.txt

Run:

    "$HOME/.venvs/comp644-eda/bin/python" scripts/04_run_eda.py

The runner writes figures to outputs/figures/ and CSV tables to outputs/tables/.

The main PySpark environment remains managed separately using pyproject.toml and uv.lock.

### Run the notebook or Python script

Launch JupyterLab from the repository root:

```powershell
.\.venv\Scripts\python.exe -m jupyterlab
```

Open `notebooks/phase4_eda.ipynb`, select the repository's `.venv` interpreter, and run all cells in order. If needed, register a named kernel:

```powershell
.\.venv\Scripts\python.exe -m ipykernel install --user --name comp644-nyc-taxi-eda --display-name "Python (COMP644 NYC Taxi EDA)"
```

To reproduce the tables and figures without Jupyter:

```powershell
.\.venv\Scripts\python.exe scripts/04_run_eda.py
```

Both entry points use `src/nyc_taxi/travel_analysis.py`. Restart the notebook kernel after editing that module. The runner saves CSV tables under `outputs/tables/` and PNG figures under `outputs/figures/`, overwriting outputs with the same names. Data is read only; `.venv`, data, and generated outputs are excluded from Git. Approximate percentiles may vary slightly between runs. Candidate restrictions are sensitivity scenarios and have not been adopted as additional exclusions.
