# Formula 1 – Big Data Analytics Project

## Authors
- **Zoé Bousquenaud**
- **Nina Remondelli**

## Project Objective

**Research question:** How have Formula 1 performance and competitive dynamics evolved between 1950 and 2025 across drivers, constructors, qualifying sessions, circuits and race reliability?

The project investigates five dimensions:
1. Historical evolution of races, drivers and constructors.
2. Driver and constructor performance across seasons and historical periods.
3. Relationship between qualifying positions and race results.
4. Performance patterns across circuits, countries and nationalities.
5. Evolution of race finishes, retirements and reliability.

## Dataset

- **Name:** Formula 1 Complete Dataset (1950–2026)
- **Source:** [Kaggle – Formula 1 Complete Dataset](https://www.kaggle.com/datasets/patelris/formula-1-complete-dataset-1950-2026)
- **Format:** 8 CSV files
- **Extracted raw size:** approximately 3.36 MB
- **Main analytical period:** 1950–2025
- **Download date:** December the 7th 2026
- **License:** [Attribution 4.0 International] (https://creativecommons.org/licenses/by/4.0/)

The dataset contains race results, qualifying sessions, races, drivers, driver standings, constructors, constructor standings and circuits.

**Temporal limitations:** qualifying data starts in 1994; official constructor standings start in 1958. The 2026 season is excluded because it is incomplete in the downloaded dataset.

## Architecture and Storage

The project follows a Medallion Architecture on Onyxia S3:

- **Bronze:** eight original Kaggle CSV files, preserved without modification.
- **Silver:** cleaned, typed and validated datasets produced with PySpark. The target model contains eight tables: `results`, `qualifying`, `races`, `drivers`, `driver_standings`, `constructors`, `constructor_standings` and `circuits`.
- **Gold:** analytical datasets for seasonal performance, driver and constructor performance, qualifying versus race results, circuit analysis and reliability.
- **Catalog and query engine:** Apache Iceberg, Polaris and Trino (planned).
- **Independent validation:** DuckDB (planned).

### S3 locations

- **Bronze:** `s3://<ON YXIA_BUCKET>/formula1/bronze/`
- **Silver:** `s3://<ONYXIA_BUCKET>/formula1/silver/`
- **Gold:** `s3://<ONYXIA_BUCKET>/formula1/gold/`

The first Silver implementation currently contains four Parquet tables covering 1958–2025. It is an intermediate version and will be extended to the complete eight-table model and the 1950–2025 analytical period. Bronze remains unchanged.

## Project Structure

```text
Bigdata_project_Formula_One/
├── README.md
├── evidence/
├── src/
│   ├── spark/
│   ├── trino/
│   ├── verification/
│   └── upload_bronze.sh
└── k8s/
```

## Reproduction Procedure

1. Download and extract the Kaggle dataset.
2. Upload the eight original CSV files to the Bronze S3 prefix.
3. Start the Onyxia `vscode-pyspark` environment and configure access to S3.
4. Run the PySpark audit and Bronze-to-Silver transformation scripts.
5. Validate row counts, schemas, keys, missing values and Bronze/Silver differences.
6. Register the Silver Iceberg tables in Polaris.
7. Use Trino to build the Gold analytical tables and answer the research questions.
8. Run independent validation with DuckDB.
9. Consult the `evidence/` directory for execution screenshots and verification results.

See the scripts in `src/` for the exact commands and implementation details.

## Technologies

Python · PySpark · Apache Spark · Apache Iceberg · Polaris · Trino · DuckDB · S3 · Kubernetes · Onyxia