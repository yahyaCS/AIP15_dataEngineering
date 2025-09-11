# AWS Data Engineering Project — Task 1 (Rides) & Task 2 (CloudWatch Logs)

## Overview 

This repository contains all artifacts, scripts, and instructions for two lab tasks:

- Task 1 — Rides dataset ingestion & ETL
Catalog CSV in S3, run Glue ETL to clean & feature-engineer, store Parquet partitioned by date, and query with Athena.

- Task 2 — CloudWatch Logs ETL
Export CloudWatch logs to S3 (CSV), run Glue ETL to clean logs and produce a processed CSV, catalog with Glue crawler, and query with Athena.

## Repo layout

| Folder / File Path                   | Purpose                                                                |
| ------------------------------------ | ---------------------------------------------------------------------- |
| **Task1\_Rides/**                    | Task 1: Ride bookings ETL and queries                                  |
| `data/ncr_ride_bookings.csv`      | Raw rides dataset uploaded to S3 (input for Glue ETL)                  |
| `scripts/glue_transform_rides.py` | Glue ETL script for cleaning, feature engineering, and writing Parquet |
|  `screenshots/*.png`               | Screenshots for Task 1 (S3, Glue, Athena, etc.)                        |
| **Task2\_Logs/**                     | Task 2: CloudWatch logs ETL and queries                                |
| `data/cloudwatch_exported.csv`    | Exported raw CloudWatch logs in CSV format (uploaded to S3)            |
| `scripts/glue_logs_parse.py`      | Glue ETL script for cleaning/transforming 
| `screenshots/*.png`               | Screenshots for Task 2 (S3, Glue, Athena)                              |
| **README.md**                        | Main documentation for both tasks (setup, steps, queries, screenshots) |


## Task 1 - Rides (Step by Step)

1. Upload CSV to S3

    - Upload Task1_Rides/data/ncr_ride_bookings.csv → s3://data-engineering-aip15/raw/.

2. Create Glue database

    - Glue → Databases → Add database rides_db.

3. Create & run Glue Crawler (raw)

    - Glue → Crawlers → Add crawler
        - Data store: s3://data-engineering-aip15/raw/
        - IAM role: GlueExecutionRole-aip11
        - Database: rides_db

    - Run crawler → should create table rides_raw.

4. Create Glue ETL job

    - Glue → Jobs → Add job glue-transform-rides
        - Type: Spark (PySpark), Role: GlueExecutionRole-<project>, Worker: G.1X × 2
        - Script: Task1_Rides/scripts/glue_transform_rides.py
            - Reads rides_raw (Data Catalog) or S3 CSV
            - Cleans types, creates timestamp + date, feature engineering (hour_of_day, price_per_km, is_completed, driver_rating_bucket)
            - Writes Parquet (snappy) partitioned by date to s3://<your-bucket>/processed/rides/.

    - Run job → monitor logs in CloudWatch (/aws-glue/jobs/output).

5. Catalog processed output

    - Add & run crawler on s3://<your-bucket>/processed/rides/ → database rides_db
    - Result: table rides_processed.

## Task 2 — CloudWatch Logs (step-by-step)

1. Upload exported CloudWatch CSV

    - Upload Task2_Logs/data/cloudwatch_exported.csv → s3://data-engineering-aip15-logs/raw/

2. Glue ETL job

    - Glue → Jobs → Add job glue-logs-parse
        - Type: Spark (PySpark), Role: GlueExecutionRole-aip11
        - Script: Task2_Logs/scripts/glue_logs_parse.py (reads CSV, normalizes timestamp, log_level, message_clean, date, name if available)
        - Output: s3://data-engineering-aip15-logs/processed/processed.csv (CSV) 

    - Run job → monitor CloudWatch logs

3. Create Glue Crawler (processed)

    - Point crawler to s3://data-engineering-aip15-logs/processed/

    - Database: cloudwatch_logs_db → creates table processed

## Screenshots

### Task 1

1. **S3 raw CSV listing**

![alt text](task1_rides/screenshots/s3_raw_listing.png)

2. **S3 Processed listings**

![alt text](task1_rides/screenshots/s3_processed_listing.png)

3. **Crawler succeeded screen**

![alt text](task1_rides/screenshots/glue_crawler_run.png)

4. **Glue Table Schema**

![alt text](task1_rides/screenshots/glue_table_schema.png)

5. **Athena query + result showing sample rows**

![alt text](task1_rides/screenshots/athena_select_raw.png)

### Task 2

1. **S3 exported CloudWatch CSV**

![alt text](task2_logs/screenshots/s3_cloudwatch_raw.png)

2. **Glue job run details**

![alt text](task2_logs/screenshots/glue_job_run_logs.png)

3. **S3 processed folder**

![alt text](task2_logs/screenshots/s3_processed_csv.png)

4. **Crawler succeeded screen**

![alt text](task2_logs/screenshots/glue_crawler_processed.png)

5. **Athena query showing `Filter by level`**

![alt text](task2_logs/screenshots/q3.png)
