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

A separate later branch of the project will use Spark Structured Streaming with a historical subset emitted incrementally to simulate arriving taxi events.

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
Phase 5+: modeling, streaming and integration   PENDING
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

Zone-level features specifically prepared for
K-Means clustering are planned for a later phase.
They are not yet implemented.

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

TBD.

The project plans to use Spark Structured Streaming with a historical subset of TLC records emitted incrementally to simulate arriving taxi events.

The streaming implementation will be developed after the core batch and analytical pipeline is working.

The project will not claim that historical TLC records constitute a true real-time NYC taxi feed.

## Machine Learning

TBD.

### K-Means Clustering

Planned purpose:

Group NYC taxi zones based on similar demand and travel characteristics.

Planned grain:

> one row per taxi zone

Potential features include:

- average hourly demand,
- temporal demand distribution,
- weekend demand share,
- average/median trip duration,
- average trip speed.

Clustering features will be standardized before K-Means.

Candidate K values will be evaluated using Silhouette score together with substantive cluster interpretation.

No clustering results are reported until the experiments are actually performed.

### Demand Prediction

Planned target:

> observed hourly Yellow Taxi pickup count by location and time

Planned grain:

> one row per taxi-zone-hour

Planned methods:

- historical-average baseline,
- Linear Regression,
- Random Forest Regression.

Planned metrics:

- MAE,
- RMSE.

Evaluation will use chronological holdout rather than a random split.

No demand-model results are reported until the experiments are run and validated.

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
        v
04_run_eda.py (Phase 4 DuckDB EDA)
```

### Automated Tests

The combined Phase 2 and Phase 3 suite currently
contains 14 passing automated tests.

The original Phase 2 validation suite contributed
five tests, with nine additional Phase 3 tests.

The Phase 3 tests cover feature engineering,
geographic enrichment, demand aggregation,
zero-hour handling, windows, and boundaries.

Latest recorded full-suite result (2026-10-13):

`14 passed`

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

### Planned Remaining Workflow

```text
04_run_eda.py
        ↓
05_run_clustering.py
        ↓
06_run_demand_models.py
        ↓
07_prepare_stream_data.py
        ↓
08_stream_producer.py
        ↓
09_run_streaming.py
```

Those later scripts are not considered implemented simply because placeholder files exist.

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

Later test work will include:

- feature-engineering validation,
- aggregation invariants,
- zero-hour handling,
- model-ready dataset construction checks,
- leakage checks,
- ML evaluation checks,
- streaming validation.

## Results

EDA findings now exist; ML and streaming remain pending.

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

Additional limitations will be documented after EDA, modeling, and streaming evaluation.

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

Phone implemented and validated Phases 0–3, covering environment setup, data acquisition, cleaning, feature engineering, geographic enrichment, and Spark analytical transformations.

Joey is responsible for Phase 4 exploratory data analysis, travel-time analysis, and visualizations.

Both members cross-review the project and are expected to understand the entire system.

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
