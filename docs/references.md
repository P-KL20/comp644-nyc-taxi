# Project References

## Data Sources

### NYC Taxi & Limousine Commission

1. New York City Taxi & Limousine Commission. (n.d.). **TLC Trip Record Data**. https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

   Primary source of the 36 monthly Yellow Taxi Trip Record Parquet files covering January 2023 through December 2025.

2. New York City Taxi & Limousine Commission. (n.d.). **Data Dictionary — Yellow Taxi Trip Records**. https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf

   Reference for source variables, trip timestamps, location identifiers, trip distance, fare-related fields, and other Yellow Taxi record definitions.

3. New York City Taxi & Limousine Commission. (n.d.). **Taxi Zone Lookup Table**. https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv

   Reference dataset used for LocationID validation, Taxi Zone enrichment, borough identification, and geographic aggregation.

4. New York City Taxi & Limousine Commission. (n.d.). **Taxi Zone Geographic Data / Shapefile**. https://d37ci6vzurychx.cloudfront.net/misc/taxi_zones.zip

   Geographic boundary dataset acquired as supporting reference material. The implemented geographic enrichment and pickup analysis use the Taxi Zone Lookup Table rather than shapefile geometry.

The individual monthly Yellow Taxi source URLs, file sizes, row counts, and schema signatures are documented in [data_manifest.csv](data_manifest.csv).

## Big Data Processing and Storage

The following official documentation provides technical references for the processing, storage, machine-learning, and streaming technologies used in this project.

5. Apache Software Foundation. **Apache Spark 4.2.0 Documentation**. https://spark.apache.org/docs/4.2.0/

   Reference for the Spark execution environment, configuration, and distributed processing framework.

6. Apache Software Foundation. **PySpark 4.2.0 Documentation**. https://spark.apache.org/docs/4.2.0/api/python/index.html

   Reference for Python-based Spark DataFrame operations, schema handling, transformations, joins, and aggregations.

7. Apache Software Foundation. **Spark SQL, DataFrames and Datasets Guide — 4.2.0**. https://spark.apache.org/docs/4.2.0/sql-programming-guide.html

   Reference for structured data processing, Spark SQL, geographic enrichment, broadcast joins, analytical window operations, and partitioned data processing.

8. Apache Software Foundation. **Machine Learning Library (MLlib) Guide — 4.2.0**. https://spark.apache.org/docs/4.2.0/ml-guide.html

   Reference for feature preparation, standardization, K-Means clustering, Linear Regression, Random Forest Regression, model evaluation, and model persistence.

9. Apache Software Foundation. **Structured Streaming Programming Guide — 4.2.0**. https://spark.apache.org/docs/4.2.0/streaming/index.html

   Reference for incremental file ingestion, micro-batch processing, event-time window aggregation, streaming output modes, and checkpoint-based recovery.

10. Apache Software Foundation. **Apache Parquet Documentation**. https://parquet.apache.org/docs/

   Reference for columnar storage, compression, schema representation, and the Parquet file format.

## Data Analysis and Visualization

11. DuckDB. **DuckDB Documentation**. https://duckdb.org/docs/

   Reference for SQL-based exploratory analysis, direct Parquet queries, analytical aggregation, and local analytical processing.

12. pandas Development Team. **pandas Documentation**. https://pandas.pydata.org/docs/

   Reference for tabular data manipulation, analytical summary tables, and dashboard inputs.

13. NumPy Developers. **NumPy Documentation**. https://numpy.org/doc/

   Reference for numerical operations and array-based data processing.

14. Matplotlib Development Team. **Matplotlib Documentation**. https://matplotlib.org/stable/

   Reference for static analytical figures, geographic visualizations, and chart formatting.

15. seaborn Developers. **seaborn Documentation**. https://seaborn.pydata.org/

   Reference for statistical visualization, demand-pattern heatmaps, and exploratory figures.

16. Streamlit. **Streamlit Documentation**. https://docs.streamlit.io/

   Reference for the interactive analytics dashboard, data tables, charts, user-interface controls, and cached data loading.

## Development and Reproducibility

17. Project Jupyter. **JupyterLab Documentation**. https://jupyterlab.readthedocs.io/en/stable/

   Reference for notebook-based exploratory data analysis and interactive execution.

18. Astral. **uv Documentation**. https://docs.astral.sh/uv/

   Reference for Python environment management, dependency resolution, and locked dependency synchronization.

19. pytest Development Team. **pytest Documentation**. https://docs.pytest.org/en/stable/

   Reference for automated testing, test fixtures, assertions, and regression verification.

## Reproducibility

The software versions and dependency configurations associated with the project are recorded in:

- [pyproject.toml](../pyproject.toml)
- [uv.lock](../uv.lock)
- [requirements-eda.txt](../requirements-eda.txt)

The main Spark and dashboard environment and the exploratory analysis environment are managed separately.

Project-specific implementation decisions, validation procedures, experimental configurations, and numerical results are documented in the corresponding technical documents within this repository.