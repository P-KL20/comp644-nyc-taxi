# Phase 1 Raw Schema Audit

Generated (UTC): 2026-09-30T22:24:42.940759+00:00

## Raw Dataset Summary

- Raw Yellow Taxi files: 36
- Total raw size in bytes: 2158718630
- Total raw trip rows: 128202548
- Distinct raw schema variants: 3

## Schema Variant 1

- Signature: `1017cfb70a21`
- Number of files: 23

### Files

- `data/raw/yellow/2023/yellow_tripdata_2023-02.parquet`
- `data/raw/yellow/2023/yellow_tripdata_2023-03.parquet`
- `data/raw/yellow/2023/yellow_tripdata_2023-04.parquet`
- `data/raw/yellow/2023/yellow_tripdata_2023-05.parquet`
- `data/raw/yellow/2023/yellow_tripdata_2023-06.parquet`
- `data/raw/yellow/2023/yellow_tripdata_2023-07.parquet`
- `data/raw/yellow/2023/yellow_tripdata_2023-08.parquet`
- `data/raw/yellow/2023/yellow_tripdata_2023-09.parquet`
- `data/raw/yellow/2023/yellow_tripdata_2023-10.parquet`
- `data/raw/yellow/2023/yellow_tripdata_2023-11.parquet`
- `data/raw/yellow/2023/yellow_tripdata_2023-12.parquet`
- `data/raw/yellow/2024/yellow_tripdata_2024-01.parquet`
- `data/raw/yellow/2024/yellow_tripdata_2024-02.parquet`
- `data/raw/yellow/2024/yellow_tripdata_2024-03.parquet`
- `data/raw/yellow/2024/yellow_tripdata_2024-04.parquet`
- `data/raw/yellow/2024/yellow_tripdata_2024-05.parquet`
- `data/raw/yellow/2024/yellow_tripdata_2024-06.parquet`
- `data/raw/yellow/2024/yellow_tripdata_2024-07.parquet`
- `data/raw/yellow/2024/yellow_tripdata_2024-08.parquet`
- `data/raw/yellow/2024/yellow_tripdata_2024-09.parquet`
- `data/raw/yellow/2024/yellow_tripdata_2024-10.parquet`
- `data/raw/yellow/2024/yellow_tripdata_2024-11.parquet`
- `data/raw/yellow/2024/yellow_tripdata_2024-12.parquet`

### Columns

| Column | Spark Type | Nullable |
|---|---|---|
| `VendorID` | `int` | True |
| `tpep_pickup_datetime` | `timestamp_ntz` | True |
| `tpep_dropoff_datetime` | `timestamp_ntz` | True |
| `passenger_count` | `bigint` | True |
| `trip_distance` | `double` | True |
| `RatecodeID` | `bigint` | True |
| `store_and_fwd_flag` | `string` | True |
| `PULocationID` | `int` | True |
| `DOLocationID` | `int` | True |
| `payment_type` | `bigint` | True |
| `fare_amount` | `double` | True |
| `extra` | `double` | True |
| `mta_tax` | `double` | True |
| `tip_amount` | `double` | True |
| `tolls_amount` | `double` | True |
| `improvement_surcharge` | `double` | True |
| `total_amount` | `double` | True |
| `congestion_surcharge` | `double` | True |
| `Airport_fee` | `double` | True |

## Schema Variant 2

- Signature: `36cbec7cf3a6`
- Number of files: 1

### Files

- `data/raw/yellow/2023/yellow_tripdata_2023-01.parquet`

### Columns

| Column | Spark Type | Nullable |
|---|---|---|
| `VendorID` | `bigint` | True |
| `tpep_pickup_datetime` | `timestamp_ntz` | True |
| `tpep_dropoff_datetime` | `timestamp_ntz` | True |
| `passenger_count` | `double` | True |
| `trip_distance` | `double` | True |
| `RatecodeID` | `double` | True |
| `store_and_fwd_flag` | `string` | True |
| `PULocationID` | `bigint` | True |
| `DOLocationID` | `bigint` | True |
| `payment_type` | `bigint` | True |
| `fare_amount` | `double` | True |
| `extra` | `double` | True |
| `mta_tax` | `double` | True |
| `tip_amount` | `double` | True |
| `tolls_amount` | `double` | True |
| `improvement_surcharge` | `double` | True |
| `total_amount` | `double` | True |
| `congestion_surcharge` | `double` | True |
| `airport_fee` | `double` | True |

## Schema Variant 3

- Signature: `dced60f51d43`
- Number of files: 12

### Files

- `data/raw/yellow/2025/yellow_tripdata_2025-01.parquet`
- `data/raw/yellow/2025/yellow_tripdata_2025-02.parquet`
- `data/raw/yellow/2025/yellow_tripdata_2025-03.parquet`
- `data/raw/yellow/2025/yellow_tripdata_2025-04.parquet`
- `data/raw/yellow/2025/yellow_tripdata_2025-05.parquet`
- `data/raw/yellow/2025/yellow_tripdata_2025-06.parquet`
- `data/raw/yellow/2025/yellow_tripdata_2025-07.parquet`
- `data/raw/yellow/2025/yellow_tripdata_2025-08.parquet`
- `data/raw/yellow/2025/yellow_tripdata_2025-09.parquet`
- `data/raw/yellow/2025/yellow_tripdata_2025-10.parquet`
- `data/raw/yellow/2025/yellow_tripdata_2025-11.parquet`
- `data/raw/yellow/2025/yellow_tripdata_2025-12.parquet`

### Columns

| Column | Spark Type | Nullable |
|---|---|---|
| `VendorID` | `int` | True |
| `tpep_pickup_datetime` | `timestamp_ntz` | True |
| `tpep_dropoff_datetime` | `timestamp_ntz` | True |
| `passenger_count` | `bigint` | True |
| `trip_distance` | `double` | True |
| `RatecodeID` | `bigint` | True |
| `store_and_fwd_flag` | `string` | True |
| `PULocationID` | `int` | True |
| `DOLocationID` | `int` | True |
| `payment_type` | `bigint` | True |
| `fare_amount` | `double` | True |
| `extra` | `double` | True |
| `mta_tax` | `double` | True |
| `tip_amount` | `double` | True |
| `tolls_amount` | `double` | True |
| `improvement_surcharge` | `double` | True |
| `total_amount` | `double` | True |
| `congestion_surcharge` | `double` | True |
| `Airport_fee` | `double` | True |
| `cbd_congestion_fee` | `double` | True |

## Taxi Zone Lookup Audit

- Lookup rows: 265
- Lookup columns: 4

| Column | Spark Type | Nullable |
|---|---|---|
| `LocationID` | `int` | True |
| `Borough` | `string` | True |
| `Zone` | `string` | True |
| `service_zone` | `string` | True |
