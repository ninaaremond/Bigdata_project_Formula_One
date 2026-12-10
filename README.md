# Formula 1 – Big Data Analytics Project

## Authors
- **BOUSQUENAUD Zoé**
- **REMONDELLI Nina**

## Prerequisites
- An Onyxia account with an S3 bucket (`user-<namespace>`) and a **vscode-pyspark** service (Spark 4.3, Python 3, AWS CLI). The scripts fit the default 2 Gi memory limit.
- Valid S3 credentials in the terminal: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_S3_ENDPOINT` (injected by Onyxia; if expired, copy a fresh block from *My account → Connect to storage*).
- The 8 CSV files of the Kaggle dataset below, downloaded locally into `data/`.

## Dataset
- **Name:** Formula 1 Complete Dataset (1950–2026) – **URL:** https://www.kaggle.com/datasets/patelris/formula-1-complete-dataset-1950-2026
- **License:** CC BY 4.0 – **Downloaded:** 7 December 2026 – **Size:** 8 CSV files, ≈ 3.36 MB (43,369 rows)
- **Tables:** results, qualifying, races, drivers, driver_standings, constructors, constructor_standings, circuits.

## Problem statement
How have Formula 1 performance and competitive dynamics evolved between 1950 and 2025 across drivers, constructors, qualifying sessions, circuits and race reliability? We build a Bronze → Silver → Gold pipeline with PySpark on Onyxia S3 and produce season-level and driver/constructor-level indicators (field size, distinct winners, wins, points, podiums, grid-to-finish gains). The 2026 season is excluded (incomplete); qualifying data starts in 1994 and the constructors' championship in 1958.

## S3 paths
| Layer | Path | Content |
|---|---|---|
| Bronze (raw) | `s3://<bucket>/formula1/bronze/` | 8 original CSV files, unchanged |
| Silver | `s3://<bucket>/formula1/silver/<table>/` | 8 cleaned Parquet tables (43,185 rows) |
| Gold | `s3://<bucket>/formula1/gold/<table>/` | `season_overview` (76 rows), `driver_performance` (3,106), `constructor_performance` (940), `qualifying_analysis` (10,973) |

`<bucket>` is the Onyxia namespace, e.g. `user-z-bousquenaud-ece` or `user-n-remondelli-ece`; the Spark scripts read it from `$KUBERNETES_NAMESPACE`.

## Reproduction
Run from the repository root in the vscode-pyspark terminal:
```bash
git clone https://github.com/ninaaremond/Bigdata_project_Formula_One.git && cd Bigdata_project_Formula_One
export LAB_BUCKET_NAME=$KUBERNETES_NAMESPACE
aws s3 ls s3://$LAB_BUCKET_NAME/                         # 0. check S3 credentials
bash src/upload_bronze.sh data                          # 1. Bronze: upload the 8 CSV files
spark-submit src/spark/01_audit_bronze.py               # 2. audit raw data
spark-submit src/spark/02_bronze_to_silver.py           # 3. Silver: clean, filter, PK/FK checks, write Parquet
spark-submit src/spark/03_compare_bronze_silver.py      # 4. Bronze vs Silver comparison
spark-submit src/spark/04_gold_season_overview.py       # 5. Gold tables
spark-submit src/spark/05_gold_driver_performance.py
spark-submit src/spark/06_gold_constructor_performance.py
spark-submit src/spark/07_gold_qualifying_analysis.py
aws s3 ls s3://$LAB_BUCKET_NAME/formula1/ --recursive --human-readable   # 6. check outputs
# 7. Independent verification of Gold using DuckDB
python src/verification/verify_duckdb.py
```
- Logs: append `2>&1 | tee evidence/spark_evidence/<script>_evidence.txt` to keep a trace.
- **Restart:** every script writes in `overwrite` mode, so any step can be re-run alone (Gold scripts only need Silver). On `403` / `InvalidAccessKeyId`, refresh the S3 credentials and re-run. If the VS Code window disconnects during a job (memory limit), run it in the background: `nohup spark-submit --driver-memory 768m <script> > <log> 2>&1 &`.
- Details: `docs/BRONZE_TO_SILVER.md`, `docs/SILVER_TO_GOLD.md`; proofs of execution: `evidence/`.

**Stack:** S3 (Onyxia) · PySpark / Spark 4.3 · Parquet · DuckDB (independent verification).
