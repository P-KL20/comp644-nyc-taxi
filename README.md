# NYC Taxi Demand & Travel-Time Analysis

COMP 644 – Big Data

## Team Members

- Phone Pyae Zaw
- Joey Soliman

## Problem

Taxi pickup activity and trip travel times vary across time and location in New York City. This project will use large-scale NYC Yellow Taxi trip records to analyze temporal and spatial patterns in observed taxi pickup activity and trip duration.

## Research Question

How do time and pickup location relate to observed Yellow Taxi pickup demand and trip duration in New York City?

## Project Scope

- Primary dataset: NYC TLC Yellow Taxi trip records
- Planned period: 2023–2025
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

TBD — architecture diagram will be added after the pipeline components are implemented and verified.

## Dataset

TBD — Phase 1 will document exact files, source, schema, row counts, column counts, and raw data size.

## Data Volume

TBD — actual values will be recorded after data acquisition.

## Project Structure

```text
comp644-nyc-taxi/
├── README.md
├── pyproject.toml
├── uv.lock
├── .python-version
├── .gitignore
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
├── scripts/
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
├── dashboard/
│   └── app.py
├── tests/
│   ├── test_features.py
│   ├── test_validation.py
│   ├── test_aggregation.py
│   └── test_model_data.py
├── outputs/
│   ├── figures/
│   ├── tables/
│   ├── models/
│   └── logs/
└── docs/
    ├── data_manifest.csv
    ├── data_dictionary.md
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

TBD after GitHub repository creation.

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

TBD — Phase 1 will acquire and verify the NYC TLC Yellow Taxi files for 2023–2025 and the supporting Taxi Zone data.

## Batch Pipeline

TBD.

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

## Storage Design

Raw TLC files will be preserved unchanged for reproducibility.

The project will maintain separate storage layers:

```text
Raw data
    ↓
Curated data
    ↓
Analytical / model-ready data
```

Curated outputs are planned to use partitioned Parquet storage, primarily organized by year and month.

The storage design will be finalized and documented after the source data and schemas are inspected.

## Spark Transformations

TBD.

Planned Spark operations include:

- schema validation and standardization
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

## Machine Learning

TBD.

The planned machine-learning components are:

### K-Means Clustering

Planned purpose:

Group NYC taxi zones based on similar demand and travel characteristics.

### Demand Prediction

Planned target:

Observed hourly Yellow Taxi pickup count by location and time.

Planned methods:

- historical-average baseline
- Linear Regression
- Random Forest Regression

Planned evaluation metrics:

- MAE
- RMSE

Model evaluation will use chronological holdout rather than a random split.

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

TBD as pipeline scripts are implemented.

The planned script sequence is:

```text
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

Detailed execution instructions will be added as each stage is implemented and tested.

## Testing

TBD.

Planned tests include validation of:

- feature engineering
- data-quality rules
- aggregation logic
- model-ready dataset construction

The Spark smoke test provides the initial Phase 0 environment verification.

## Results

No results are reported yet.

Results will be added only after the corresponding data processing, analyses, and experiments have been executed and validated.

No metrics, findings, row counts, data sizes, model performance values, or conclusions will be reported before they are actually measured.

## Limitations

TBD.

Known areas that will require discussion include:

- observed Yellow Taxi pickups are not the same as total latent transportation demand
- the project analyzes Yellow Taxi records rather than all NYC transportation modes
- geographic analysis is based on Taxi Zones rather than road-level GPS trajectories
- source data may contain missing, incorrect, or unusual records
- 2025 may represent a different transportation environment from earlier years
- predictive relationships do not establish causality

Additional limitations will be documented based on the actual data and results.

## Reproducibility

Project dependencies are managed using:

- `uv`
- `pyproject.toml`
- `uv.lock`
- `.python-version`

Raw source data will be kept separate from generated curated and analytical datasets.

The repository will document:

- environment requirements
- setup steps
- data sources
- processing sequence
- storage structure
- experiment configuration
- outputs
- team contributions

The goal is for both team members to be able to reproduce and explain the complete project.

## Team Contributions

Contribution evidence will be maintained throughout development in:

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

Both team members are expected to understand and be able to explain the complete project, not only the components they primarily implement.

## References

References will be maintained progressively in:

```text
docs/references.md
```

Project references will include the official NYC TLC data sources, relevant Apache Spark/PySpark documentation, and any external technical sources or code examples actually consulted during development.