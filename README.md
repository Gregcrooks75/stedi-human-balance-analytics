# STEDI Human Balance Analytics

## Project Overview

This project implements an AWS data lakehouse pipeline for
STEDI Step Trainer sensor data.

The pipeline processes customer, accelerometer, and Step Trainer
data to prepare datasets for machine learning.

## Technologies

- AWS S3
- AWS Glue
- Apache Spark / PySpark
- AWS Athena
- Python
- SQL

## Data Pipeline

### Landing Zone
Stores the original JSON datasets.

- customer_landing: 956 records
- accelerometer_landing: 81,273 records
- step_trainer_landing: 28,680 records

### Trusted Zone
Filters data according to research-sharing consent.

- customer_trusted: 482 records
- accelerometer_trusted: 40,981 records
- step_trainer_trusted: 14,460 records

### Curated Zone
Prepares datasets for machine learning.

- customers_curated: 482 records
- machine_learning_curated: 43,681 records

## Validation

The pipeline passed 17 automated validation checks,
including row counts, research consent, timestamp
consistency, and sensor-record relationships.

Note: Matching row counts and sensor records does not
independently establish device ownership because the
source customer serial numbers are reused.

## Repository Structure

- sql/: Athena landing table creation scripts
- scripts/: AWS Glue PySpark transformation scripts
- screenshots/: Required Athena query screenshots

## Privacy

Only data from customers who agreed to research sharing
is included in the trusted and curated datasets.

Raw customer data and sensor datasets are not included
in this repository.
