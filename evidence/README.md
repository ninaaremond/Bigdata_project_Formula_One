# Evidence

Every screenshot must show the Onyxia namespace and the date/time: run
`echo "$KUBERNETES_NAMESPACE"; date` in the terminal before taking it.

## Screenshots (numbered)

| File | What it shows | Command |
|------|---------------|---------|
| 01_s3_bronze.png | Raw CSV files in S3 (Bronze) | `aws s3 ls s3://$KUBERNETES_NAMESPACE/formula1/bronze/ --human-readable --summarize` |
| 02_spark_bronze_to_silver.png | End of the Silver Spark run (checks + summary) | `tail -40 evidence/spark_evidence/02_bronze_to_silver_evidence.txt` |
| 03_s3_silver.png | The 8 Silver Parquet tables in S3 | `aws s3 ls s3://$KUBERNETES_NAMESPACE/formula1/silver/ --recursive --human-readable --summarize` |
| 04_spark_gold.png | End of the Gold Spark runs (quality checks) | `grep -A8 "QUALITY CHECKS" evidence/spark_evidence/0[4-7]_*` |
| 05_s3_gold.png | The Gold Parquet tables in S3 | `aws s3 ls s3://$KUBERNETES_NAMESPACE/formula1/gold/ --recursive --human-readable --summarize` |
| 06_duckdb_verification.png | Independent check of a Gold result with DuckDB | end of the verification run (`src/verification/`) |

## Execution logs (`spark_evidence/`)

| File | Script |
|------|--------|
| 01_audit_bronze_evidence.txt | `src/spark/01_audit_bronze.py` |
| 02_bronze_to_silver_evidence.txt | `src/spark/02_bronze_to_silver.py` |
| 04_gold_season_overview_evidence.txt | `src/spark/04_gold_season_overview.py` |
| 05_gold_driver_performance_evidence.txt | `src/spark/05_gold_driver_performance.py` |
| 06_gold_constructor_performance_evidence.txt | `src/spark/06_gold_constructor_performance.py` |
| 07_gold_qualifying_analysis_evidence.txt | `src/spark/07_gold_qualifying_analysis.py` |
