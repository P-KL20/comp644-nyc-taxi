# NYC Taxi Demand & Travel-Time Analysis

COMP 644 – Big Data

## Team Members

- Phone Pyae Zaw
- Joey Soliman

## Problem

Taxi pickup activity and trip travel times vary across time and location in New York City. This project uses large-scale NYC Yellow Taxi trip records to analyze temporal and spatial patterns in observed taxi pickup activity and trip duration.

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
  - Historical demand baseline
  - Linear Regression
  - Random Forest Regression
- Visualization: static analytical figures and a lightweight dashboard
- Weather enrichment: optional/future work after the core pipeline is complete

## Architecture

TBD — the final architecture diagram will be added after the major pipeline components are implemented and verified.

The planned high-level architecture is:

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
Feature Engineering
        ↓
Taxi Zone Enrichment
        ↓
Partitioned Curated Parquet
        ↓
Analytical Datasets
        ↓
EDA / Travel-Time Analysis / Machine Learning
```

A separate Spark Structured Streaming branch will later reuse compatible validation and transformation logic on a historical subset emitted incrementally as simulated arriving data.

## Dataset

Primary dataset: NYC Taxi & Limousine Commission (TLC) Yellow Taxi Trip Records.

Project period: 2023–2025.

Raw format: Monthly Parquet files.

Raw file count: 36 monthly Yellow Taxi files.

Supporting data:

- NYC TLC Taxi Zone lookup CSV
- NYC TLC Taxi Zone geographic shapefile

Raw-data grain:

> One row represents one recorded Yellow Taxi trip.

The Phase 1 schema audit found three distinct raw schema variants:

1. January 2023
2. February 2023 through December 2024
3. January 2025 through December 2025

Important Phase 1 schema observations include:

- January 2023 contains several numeric fields with different raw Spark types from later files.
- January 2023 uses `airport_fee`, while later raw schemas use `Airport_fee`.
- 2025 contains an additional `cbd_congestion_fee` field.
- Raw schema differences are documented but are not standardized during Phase 1.

The complete schema details are documented in:

```text
docs/schema_audit.md
docs/data_dictionary.md
```

Canonical schema harmonization and cleaning decisions will be performed during Phase 2.

## Data Volume

Phase 1 verified the following raw-data inventory:

- Yellow Taxi monthly files: 36
- Raw period: January 2023 through December 2025
- Raw size: 2,158,718,630 bytes
- Human-readable raw size reported by `du -sh`: approximately 2.1 GB
- Raw trip rows: 128,202,548
- Distinct raw schema variants: 3
- Taxi Zone lookup rows: 265
- Taxi Zone lookup columns: 4

Raw Yellow Taxi column counts:

- January 2023: 19 columns
- February 2023 through December 2024: 19 columns
- January 2025 through December 2025: 20 columns

Although the 2023–2024 files each contain 19 columns, January 2023 differs from the later 19-column files in several raw data types and in the capitalization of the airport-fee field.

The complete monthly inventory is stored in:

```text
docs/data_manifest.csv
```

The complete raw schema audit is stored in:

```text
docs/schema_audit.md
```

These values were measured from the acquired project data during Phase 1 rather than estimated in advance.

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
    ├── experiment_log.md
    ├── decision_log.md
    ├── contribution_log.md
    ├── peer_contribution_summary.md
    └── references.md
```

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

### 2. Install or Synchronize Python Dependencies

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

A successful smoke test confirms that Java, Python, PySpark, and local Spark DataFrame execution are working correctly.

## Data Acquisition

The project uses a reproducible download script for the 36 monthly NYC TLC Yellow Taxi Parquet files covering 2023–2025 and the supporting Taxi Zone reference data.

From the repository root:

```bash
chmod +x scripts/download_tlc_data.sh
./scripts/download_tlc_data.sh
```

The download script uses the official NYC TLC source locations by default.

The source locations can also be overridden through environment variables if needed:

```text
TLC_TRIP_BASE
TLC_LOOKUP_URL
TLC_ZONES_URL
```

Existing non-empty source files are not downloaded again.

The script also avoids unnecessarily re-extracting the Taxi Zone shapefile when the expected extracted shapefile is already present.

The raw Yellow Taxi files are stored locally under:

```text
data/raw/yellow/2023/
data/raw/yellow/2024/
data/raw/yellow/2025/
```

Taxi Zone reference data is stored under:

```text
data/reference/
```

Local raw, reference, generated, and analytical datasets are excluded from Git version control.

After acquisition, run the Phase 1 Spark schema audit:

```bash
uv run python scripts/01_inspect_raw_data.py
```

The Phase 1 audit:

- verifies that exactly 36 Yellow Taxi Parquet files exist,
- reads every monthly file using Spark,
- records per-file row counts,
- records per-file column counts,
- records raw Spark schemas,
- detects distinct raw schema variants,
- records raw file sizes,
- audits the Taxi Zone lookup,
- generates `docs/data_manifest.csv`,
- generates `docs/schema_audit.md`.

Current verified Phase 1 summary:

```text
Files audited: 36
Total raw size (bytes): 2158718630
Total raw rows: 128202548
Schema variants: 3
Taxi Zone lookup rows: 265
```

No cleaning or canonical schema conversion is performed by the Phase 1 audit. Those tasks belong to Phase 2.

## Batch Pipeline

The planned batch pipeline is:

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
Feature Engineering
        ↓
Taxi Zone Enrichment
        ↓
Partitioned Curated Parquet
        ↓
Analytical Datasets
        ↓
EDA / Travel-Time Analysis / Machine Learning
```

Phase 1 currently covers the raw data acquisition and schema-audit portion of this pipeline.

Later stages will be documented only after they are implemented and validated.

## Storage Design

Raw TLC files are preserved unchanged for reproducibility.

The project maintains separate conceptual storage layers:

```text
Raw data
    ↓
Curated data
    ↓
Analytical / model-ready data
```

The raw layer contains the original TLC source data.

Curated outputs are planned to use partitioned Parquet storage, primarily organized by year and month.

Analytical outputs will later be created at the grain required by downstream analyses, such as zone-hour observations for demand modeling and zone-level feature tables for clustering.

The Phase 1 raw schema audit is complete and documents the source schema differences. The canonical curated schema and final cleaning/type-standardization decisions will be defined during Phase 2.

Raw files will not be modified in place.

## Spark Transformations

TBD — substantive cleaning, feature engineering, geographic enrichment, aggregation, and Spark transformation work has not yet been completed.

Planned Spark operations include:

- schema harmonization
- filtering and data-quality validation
- feature engineering
- Taxi Zone lookup enrichment
- broadcast joins where appropriate
- zone-hour demand aggregation
- Spark SQL/DataFrame operations
- Spark window-function transformations
- partitioned Parquet writes

Actual implementations and transformation decisions will be documented only after they are developed and validated.

## Streaming Simulation

TBD.

The project plans to use Spark Structured Streaming with a historical subset of TLC records emitted incrementally to simulate arriving taxi events.

The streaming implementation will be developed after the core batch pipeline is working.

The project will not claim that historical TLC files constitute a real live NYC taxi feed.

## Machine Learning

TBD.

The planned machine-learning components are:

### K-Means Clustering

Planned purpose:

Group NYC taxi zones based on similar demand and travel characteristics.

The planned clustering grain is:

> one row per taxi zone

Potential features include:

- average hourly demand
- temporal demand distribution
- weekend demand share
- average/median trip duration
- average trip speed

Clustering features will be standardized before K-Means because the raw feature scales may differ substantially.

Candidate values of K will be evaluated using Silhouette score together with cluster interpretability.

No cluster results are reported until the experiments have actually been performed.

### Demand Prediction

Planned target:

Observed hourly Yellow Taxi pickup count by location and time.

The planned modeling grain is:

> one row per taxi-zone-hour

Planned methods:

- historical-average baseline
- Linear Regression
- Random Forest Regression

Planned evaluation metrics:

- MAE
- RMSE

Model evaluation will use chronological holdout rather than a random split.

The planned temporal evaluation design will be finalized before model training and checked for data leakage.

No model results are reported until the experiments have actually been run and validated.

## Visualization / Dashboard

TBD.

The project plans to produce static analytical figures and, if feasible, a lightweight dashboard using aggregated outputs.

Potential visualizations include:

- taxi demand by hour
- day-of-week × hour demand heatmap
- geographic taxi-zone demand map
- trip-duration distribution
- travel-time patterns by time period
- K-Means taxi-zone cluster visualization
- model-performance comparison
- streaming simulation results

Actual figures will be selected based on the observed data and completed analyses.

## Running the Project

The currently implemented workflow is:

```text
download_tlc_data.sh
        ↓
00_smoke_test.py
        ↓
01_inspect_raw_data.py
```

The planned full project workflow is:

```text
download_tlc_data.sh
        ↓
00_smoke_test.py
        ↓
01_inspect_raw_data.py
        ↓
02_build_curated.py
        ↓
03_build_aggregates.py
        ↓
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

Detailed execution instructions will be added as each later stage is implemented and tested.

Scripts that have not yet been implemented should not be interpreted as completed project functionality simply because placeholder files exist.

## Testing

Current completed verification includes:

- Java/Python/PySpark Spark smoke testing
- verification that all 36 monthly Yellow Taxi files exist
- verification of raw dataset size
- detection of incomplete or zero-byte source files
- Spark readability of every monthly Parquet file
- per-file row-count verification
- per-file column-count verification
- raw schema comparison
- Taxi Zone lookup inspection
- reproducible generation of the Phase 1 manifest and schema audit

Additional tests planned for later phases include:

- feature-engineering validation
- data-quality-rule validation
- aggregation invariants
- curated-dataset validation
- model-ready dataset construction checks
- leakage checks
- streaming validation

## Results

No analytical or machine-learning results are reported yet.

Phase 1 produced verified data-engineering inventory results only:

- 36 monthly Yellow Taxi files
- 2,158,718,630 raw bytes
- 128,202,548 raw trip records
- 3 raw schema variants
- 265 Taxi Zone lookup records

These values describe the acquired raw data and schema audit; they are not analytical findings about NYC taxi behavior.

Demand patterns, travel-time findings, cluster results, model metrics, and streaming results will be added only after the corresponding analyses have actually been executed and validated.

No fabricated or estimated analytical results will be reported.

## Limitations

Known areas that will require discussion include:

- observed Yellow Taxi pickups are not the same as total latent transportation demand,
- the project analyzes Yellow Taxi records rather than all NYC transportation modes,
- geographic analysis is based on TLC Taxi Zones rather than road-level GPS trajectories,
- source data may contain missing, incorrect, inconsistent, or unusual records,
- raw schemas are not identical across the complete 2023–2025 period,
- January 2023 contains some raw schema/type differences from later files,
- 2025 introduces the `cbd_congestion_fee` field,
- the `cbd_congestion_fee` field is a monetary charge and is not treated as a direct measurement of traffic congestion,
- 2025 may represent a different transportation environment from earlier years,
- predictive relationships do not establish causality.

Additional limitations will be documented based on actual data-quality profiling, EDA, modeling, and streaming results.

## Reproducibility

Project dependencies are managed using:

- `uv`
- `pyproject.toml`
- `uv.lock`
- `.python-version`

Raw source files are preserved separately from future curated and analytical datasets.

The data-acquisition script uses reproducible official TLC source locations and does not require manual URL entry under the default configuration.

The Phase 1 schema-audit script generates reproducible project evidence including:

```text
docs/data_manifest.csv
docs/schema_audit.md
```

The repository will progressively document:

- environment requirements
- setup steps
- source-data acquisition
- data sources
- raw schemas
- processing sequence
- cleaning decisions
- storage structure
- experiment configuration
- outputs
- testing
- team contributions

The goal is for both team members to be able to reproduce and explain the complete project.

## Team Contributions

Contribution evidence is maintained throughout development in:

```text
docs/contribution_log.md
docs/peer_contribution_summary.md
```

Additional evidence may include:

- Git commits
- feature branches
- pull requests
- code reviews
- meeting notes
- experiment logs
- task logs
- project files
- independent reproduction or verification of project stages

Contribution records should describe work that was actually performed rather than work that was merely assigned or planned.

Both team members are expected to understand and be able to explain the complete project, not only the components they primarily implement.

## References

Project references are maintained progressively in:

```text
docs/references.md
```

Phase 1 references include the official NYC TLC Trip Record Data source, Yellow Taxi data dictionary, Taxi Zone lookup, and Taxi Zone geographic data.

Relevant Apache Spark/PySpark, MLlib, Structured Streaming, visualization, and other technical references will be added when those technologies or external resources are actually used.

Any external tutorial, post, or adapted code used during development will also be documented.