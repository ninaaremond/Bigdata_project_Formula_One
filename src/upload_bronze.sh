#!/usr/bin/env bash
# Upload the raw Kaggle CSV files to the bronze layer
# Usage: bash src/upload_bronze.sh data
set -euo pipefail
DATA_DIR="${1:-data}"
BUCKET="${LAB_BUCKET_NAME:?export LAB_BUCKET_NAME first}"
for f in "$DATA_DIR"/*.csv; do
  aws s3 --profile 'default' cp "$f" "s3://$BUCKET/formula1/bronze/$(basename "$f")"
done
