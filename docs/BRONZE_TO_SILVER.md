# Bronze to Silver Transformation

## Overview

The Bronze-to-Silver process transforms raw Formula 1 CSV datasets into cleaned, filtered and structured Parquet tables.

The objective is to improve data quality and prepare the datasets for further analysis in the Gold layer.

## 1. Data Cleaning

The following cleaning operations are applied to all string columns:

- Remove leading and trailing whitespaces.
- Convert empty strings into NULL values.
- Convert `\N` missing-value markers into NULL values.

This ensures consistent handling of missing values across all datasets.

## 2. Data Filtering

Historical data is restricted to the following periods:

| Dataset | Period |
|---|---|
| Races | 1950–2025 |
| Results | 1950–2025 |
| Driver Standings | 1950–2025 |
| Qualifying | 1994–2025 |
| Constructor Standings | 1958–2025 |

Reference tables (circuits, constructors and drivers) are not subject to temporal filtering.

## 3. Data Quality Checks

Before writing the Silver tables, the process performs several validation checks:

- **Primary key checks:** identify duplicate key groups in reference and standings tables.
- **Foreign key checks:** identify unmatched records between fact and reference tables.
- **Referential integrity:** verify relationships between races, circuits, drivers and constructors.

The results of these checks are displayed in the execution logs.

## 4. Silver Layer Storage

The eight transformed datasets are written to the Silver layer in Apache Parquet format.

- **Storage:** S3-compatible object storage.
- **Format:** Parquet.
- **Write mode:** Overwrite.
- **Destination:** `s3a://<BUCKET>/formula1/silver/`

Each dataset is stored in its own directory.

## 5. Execution

Run the transformation using:

```bash
spark-submit src/spark/02_bronze_to_silver.py
```

To save the execution logs as project evidence:

```bash
spark-submit src/spark/02_bronze_to_silver.py > evidence/02_bronze_to_silver.txt 2>&1
```

## Expected Output

The Silver layer contains eight cleaned and filtered Parquet datasets, ready for further transformations and analytical processing in the Gold layer.
