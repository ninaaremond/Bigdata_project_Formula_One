# Formula 1 – Big Data Analytics Project

## Authors
- **Zoé Bousquenaud**
- **Nina Remondelli**

## Prerequisites

- Access to the Onyxia platform (Adaltas).
- Onyxia S3 object storage credentials.
- Python and PySpark environment (`vscode-pyspark`).
- Apache Spark with Apache Iceberg support.
- Polaris catalog access.
- Trino SQL engine.
- DuckDB for independent data validation.
- AWS CLI configured for Onyxia S3.

## Dataset

- **Name:** Formula 1 Complete Dataset (1950–2026)
- **Source:** [Kaggle – Formula 1 Complete Dataset](https://www.kaggle.com/datasets/patelris/formula-1-complete-dataset-1950-2026)
- **Format:** CSV
- **Raw data size:** 3.36 MB (3.20 MiB, extracted)
- **Number of files:** 8 CSV files
- **Analytical period:** 1958–2025
- **Main files:** `f1_results.csv`, `f1_races.csv`, `f1_constructors.csv`, `f1_constructor_standings.csv`
- **License:** To be confirmed on Kaggle.
- **Download date:** [TO COMPLETE]

### Dataset License and Attribution

The dataset is distributed under the **Creative Commons Attribution 4.0 International (CC BY 4.0)** license.

- **Source:** [Original dataset page](https://www.kaggle.com/datasets/patelris/formula-1-complete-dataset-1950-2026/data)
- **License:** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)
- **Attribution:** Original dataset creator, as credited on the source page.
- **Modifications:** The original CSV files are used as input data and processed for this project. Data transformations and cleaning are documented in the project source code.

The dataset is redistributed in this repository in accordance with the license terms, subject to the rights held by the original publisher.

## Problem Statement

This project analyzes the historical dominance of Formula 1 constructors between 1958 and 2025. It compares official championship points, race victories and podium finishes across seasons and decades. Relative championship points shares are calculated to account for changes in Formula 1 scoring systems over time.

## Research Question
Which constructor have dominated the different eras of Formula One history, and how had this dominance evolved over time ? 

## Architecture and Storage

The project follows a Medallion Architecture:

- **Bronze:** Original Kaggle CSV files stored in Onyxia S3.
- **Silver:** Cleaned, typed and enriched datasets processed with PySpark and stored as Apache Iceberg tables.
- **Gold:** Analytical tables and constructor rankings by decade, created with Trino.
- **Catalog:** Polaris manages access to Iceberg tables.
- **Validation:** DuckDB independently verifies analytical results against the original CSV files.

### S3 locations

- **Raw data:** `s3://[BUCKET]/formula1/bronze/`
- **Processed data:** `s3://[BUCKET]/warehouse/`

## Project Structure

```text
bigdata_project/
├── README.md
├── evidence/
├── src/
│   ├── spark/
│   ├── trino/
│   └── verification/
└── k8s/
```

## Reproduction Procedure

1. Download and extract the Kaggle dataset.
2. Upload the eight original CSV files to the Bronze S3 prefix.
3. Start the Onyxia `vscode-pyspark` environment.
4. Execute the PySpark pipeline to clean, validate and transform the data.
5. Write the Silver datasets as Apache Iceberg tables.
6. Register and expose the Silver tables through Polaris.
7. Execute the Trino SQL scripts to build the Gold analytical tables.
8. Run the DuckDB validation queries against the original CSV files.
9. Check the execution evidence in the `evidence/` directory.

Refer to the scripts in `src/` for the detailed commands and processing logic.

## Technologies

Python · PySpark · Apache Spark · Apache Iceberg · Polaris · Trino · DuckDB · S3 · Kubernetes · Onyxia