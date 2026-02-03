# Pandas Medallion ETL Pipeline

## Overview
This project demonstrates a production-style ETL pipeline built using **Python and Pandas**, following the **Medallion Architecture (Bronze → Silver → Gold)** commonly used in modern data platforms.

The pipeline ingests raw CSV files, applies data quality checks, cleanses and standardizes records, performs deterministic hash-based deduplication, and produces analytics-ready outputs.

---

## Architecture

Bronze (Raw Data)
→ Silver (Cleaned & Validated)
→ Gold (Business-Ready Data)

---

## Key Features

- Modular Extract, Transform, Load design
- Bronze / Silver / Gold separation
- Data validation and reject handling
- Hash-based deduplication using business keys
- Deterministic duplicate resolution
- Snowflake / SQL-compatible transformation logic
- Production-style logging and error handling

---

## Folder Structure

bronze/ # Raw input CSV files
silver/ # Clean data and rejects
gold/ # Business-ready outputs
logs/ # ETL execution logs