# Evidence

Numbered screenshots, each showing the Onyxia namespace (user-...) and the date/time
(run `echo "$KUBERNETES_NAMESPACE"; date` in the terminal before taking the screenshot).

| File | What it shows | Command |
|------|---------------|---------|
| 01_s3_bronze.png | Raw CSVs in S3 | `aws s3 --profile default ls s3://$LAB_BUCKET_NAME/formula1/bronze/ --human-readable --summarize` |
| 02_polaris_health.png | Polaris running | `kubectl get pods; curl -s http://polaris-mgmt:8182/q/health` |
| 03_trino_info.png | Trino running | `kubectl get pods; curl -s http://trino:8080/v1/info` |
| 04_spark_run.png | Spark job trace | end of `spark_run.log` |
| 05_s3_warehouse.png | Iceberg silver + gold files | `aws s3 --profile default ls s3://$LAB_BUCKET_NAME/warehouse/ --recursive` |
| 06_trino_gold.png | Gold tables and validation | end of `trino_run.log` |
| 07_duckdb_verification.png | Independent check | end of `verification_run.log` |
