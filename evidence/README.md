# Execution Evidence

This directory contains screenshots and execution logs documenting the Formula 1 data pipeline, from Bronze ingestion to Gold analytics, together with independent DuckDB validation.

All execution screenshots must clearly show the Onyxia Kubernetes namespace and the execution date and time. Before taking a screenshot, run:

```bash
echo "Namespace: $KUBERNETES_NAMESPACE"
date
```

## 1. Screenshots

Screenshots are stored in `evidence/screenshots/`.

| File | Description | Command / Evidence |
|---|---|---|
| `01_s3_bronze.png` | Raw CSV files stored in the Bronze layer on S3. | `aws s3 ls s3://$KUBERNETES_NAMESPACE/formula1/bronze/ --human-readable --summarize` |
| `02.1_spark_bronze_to_silver.png` | Bronze-to-Silver Spark execution: initial processing and cleaning. | First part of the execution log. |
| `02.2_spark_bronze_to_silver.png` | Bronze-to-Silver Spark execution: validation checks and final summary. | `tail -40 evidence/spark_evidence/02_bronze_to_silver_evidence.txt` |
| `03_s3_silver.png` | The eight cleaned Silver Parquet tables stored on S3. | `aws s3 ls s3://$KUBERNETES_NAMESPACE/formula1/silver/ --recursive --human-readable --summarize` |
| `04.1_spark_gold.png` | Gold Spark execution: season overview and driver performance. | Corresponding Gold execution logs. |
| `04.2_spark_gold.png` | Gold Spark execution: constructor performance and qualifying analysis. | Corresponding Gold execution logs. |
| `05_s3_gold.png` | The four analytical Gold Parquet tables stored on S3. | `aws s3 ls s3://$KUBERNETES_NAMESPACE/formula1/gold/ --recursive --human-readable --summarize` |

The independent DuckDB verification screenshot is stored separately in `evidence/verification_evidence/duckdb_verification.png`.

## 2. Spark Execution Logs

Spark execution logs are stored in `evidence/spark_evidence/`.

| Log file | Corresponding script | Description |
|---|---|---|
| `01_audit_bronze_evidence.txt` | `src/spark/01_audit_bronze.py` | Audits the raw Bronze datasets, including row counts, schemas and year ranges. |
| `02_bronze_to_silver_evidence.txt` | `src/spark/02_bronze_to_silver.py` | Cleans, filters and validates the Bronze datasets before writing the Silver Parquet tables. |
| `04_gold_season_overview_evidence.txt` | `src/spark/04_gold_season_overview.py` | Builds the season-level analytical table. |
| `05_gold_driver_performance_evidence.txt` | `src/spark/05_gold_driver_performance.py` | Builds the driver performance analytical table. |
| `06_gold_constructor_performance_evidence.txt` | `src/spark/06_gold_constructor_performance.py` | Builds the constructor performance analytical table. |
| `07_gold_qualifying_analysis_evidence.txt` | `src/spark/07_gold_qualifying_analysis.py` | Builds the qualifying performance analytical table. |

## 3. Independent Validation

The `evidence/verification_evidence/` directory contains:

- `duckdb_verification.png`: screenshot of the independent DuckDB validation.
- `verify_duckdb_evidence.txt`: execution log showing the verification results.

DuckDB independently checks the `season_overview` Gold table against the corresponding Bronze source data. This provides an additional validation of the analytical results outside the Spark processing pipeline.

## 4. Directory Structure

```text
evidence/
├── screenshots/
│   ├── 01_s3_bronze.png
│   ├── 02.1_spark_bronze_to_silver.png
│   ├── 02.2_spark_bronze_to_silver.png
│   ├── 03_s3_silver.png
│   ├── 04.1_spark_gold.png
│   ├── 04.2_spark_gold.png
│   └── 05_s3_gold.png
│
├── spark_evidence/
│   ├── 01_audit_bronze_evidence.txt
│   ├── 02_bronze_to_silver_evidence.txt
│   ├── 04_gold_season_overview_evidence.txt
│   ├── 05_gold_driver_performance_evidence.txt
│   ├── 06_gold_constructor_performance_evidence.txt
│   └── 07_gold_qualifying_analysis_evidence.txt
│
└── verification_evidence/
    ├── duckdb_verification.png
    └── verify_duckdb_evidence.txt
```

These materials provide execution traces and visual evidence of the Bronze, Silver and Gold layers, as well as independent validation of the final analytical output.