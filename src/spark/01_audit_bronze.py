
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import min, max

BUCKET = os.environ["KUBERNETES_NAMESPACE"]
BRONZE_PATH = f"s3a://{BUCKET}/formula1/bronze/"

FILES = [
    "f1_circuits.csv",
    "f1_constructor_standings.csv",
    "f1_constructors.csv",
    "f1_driver_standings.csv",
    "f1_drivers.csv",
    "f1_qualifying.csv",
    "f1_races.csv",
    "f1_results.csv",
]

spark = (
    SparkSession.builder
    .appName("Formula1-Bronze-Audit")
    .master("local[*]")
    .config("spark.hadoop.fs.s3a.endpoint",
            "https://" + os.environ["AWS_S3_ENDPOINT"].rstrip("/"))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider")
    .config("spark.hadoop.fs.s3a.connection.timeout", "10000")
    .config("spark.hadoop.fs.s3a.connection.establish.timeout", "5000")
    .config("spark.hadoop.fs.s3a.attempts.maximum", "1")
    .getOrCreate()
)

for filename in FILES:
    df = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(BRONZE_PATH + filename)
    )

    count = df.count()
    print(f"\n{filename} : {count} lignes | {len(df.columns)} colonnes")

    if "year" in df.columns:
        df.select(
            min("year").alias("min"),
            max("year").alias("max")
        ).show(truncate=True)

spark.stop()
