"""Read each bronze CSV from S3 and print its schema, row count and missing values.
Usage: spark-submit src/spark/explore_bronze.py f1_races.csv f1_results.csv ..."""
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = os.environ["LAB_BUCKET_NAME"]
BRONZE = f"s3a://{BUCKET}/formula1/bronze"

# Same S3 configuration as the Spark lab (07)
spark = (
    SparkSession.builder
    .appName("f1-explore-bronze")
    .master("local[*]")
    .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

for name in sys.argv[1:]:
    df = spark.read.csv(f"{BRONZE}/{name}", header=True, inferSchema=True, multiLine=True)
    print(f"\n===== {name} : {df.count()} rows =====")
    df.printSchema()
    df.show(3, truncate=False)
    # Missing values per column: real NULLs, empty strings or the '\N' marker
    df.select([
        F.count(F.when(F.col(c).isNull() | F.trim(F.col(c).cast("string")).isin("", "\\N"), c)).alias(c)
        for c in df.columns
    ]).show(truncate=False)

spark.stop()
