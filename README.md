@'
# Credit Risk Data Pipeline

An end-to-end **Credit Risk Feature Engineering & Batch Data Pipeline** built with **PySpark**, **Apache Airflow**, **Docker Compose**, and **Parquet**, following a **Medallion Architecture** (Bronze / Silver / Gold).

This repository contains the orchestrated local baseline and is designed to extend directly to **Azure** (ADLS Gen2, Azure Databricks / Microsoft Fabric, Delta Lake, and Azure Data Factory).

---

## Architecture Overview

```text
Raw CSVs (Bronze)
  ├── bureau.csv
  ├── previous_application.csv
  └── installments_payments.csv
         │
         ▼  [Parallel PySpark Ingestion — Silver Parquet]
  ├── ingest_bureau        (run_bureau.py)        → bureau_features_parquet
  ├── ingest_prev_app      (run_prev_app.py)      → prev_app_features_parquet
  └── ingest_installments  (run_installments.py)  → installments_features_parquet
         │
         ▼  [Feature Aggregation — Gold Parquet]
  └── build_train_dataset  (build_train_dataset.py) → train_features_parquet
         │
         ▼  [Train / Validation Split]
  └── split_dataset        (split_dataset.py)     → train_split_parquet / val_split_parquet    
