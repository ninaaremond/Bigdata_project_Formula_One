"""Audit the Formula 1 Bronze CSV files stored in S3.

For each file, display its row count, schema, sample records, missing values,
and year range when a `year` column is available.

To save the output as evidence, run:
    spark-submit 01_audit_bronze.py > evidence/01_bronze_audit.txt 2>&1
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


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
    .config(
        "spark.hadoop.fs.s3a.endpoint",
        "https://" + os.environ["AWS_S3_ENDPOINT"].rstrip("/"),
    )
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider",
    )
    .config("spark.hadoop.fs.s3a.connection.timeout", "10000")
    .config("spark.hadoop.fs.s3a.connection.establish.timeout", "5000")
    .config("spark.hadoop.fs.s3a.attempts.maximum", "1")
    .getOrCreate()
)

# Keep the console output focused on the audit results.
spark.sparkContext.setLogLevel("ERROR")


def print_section(title):
    """Print a clearly separated section heading."""
    print(f"\n--- {title} ---")


def print_missing_values(df):
    """Display NULL, empty-string and '\\N' counts for every column."""
    missing_expressions = [
        F.count(
            F.when(
                F.col(column).isNull()
                | F.trim(F.col(column).cast("string")).isin("", r"\N"),
                1,
            )
        ).alias(column)
        for column in df.columns
    ]

    missing_counts = df.agg(*missing_expressions).first().asDict()

    print("Missing values by column (NULL, empty string or \\N):")
    has_missing_values = False

    for column, count in missing_counts.items():
        if count > 0:
            print(f"  - {column}: {count}")
            has_missing_values = True

    if not has_missing_values:
        print("  No missing values found.")


print("\n" + "=" * 80)
print("FORMULA 1 - BRONZE DATA AUDIT")
print("=" * 80)
print(f"Source: {BRONZE_PATH}")
print(f"Files to audit: {len(FILES)}")

for filename in FILES:
    print("\n" + "=" * 80)
    print(f"TABLE: {filename}")
    print("=" * 80)

    file_path = BRONZE_PATH + filename

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(file_path)
    )

    row_count = df.count()
    column_count = len(df.columns)

    print_section("GENERAL INFORMATION")
    print(f"File: {filename}")
    print(f"Rows: {row_count:,}")
    print(f"Columns: {column_count}")

    print_section("SCHEMA")
    df.printSchema()

    print_section("SAMPLE RECORDS (FIRST 3 ROWS)")
    df.show(3, truncate=False)

    print_section("MISSING VALUES")
    print_missing_values(df)

    if "year" in df.columns:
        print_section("YEAR RANGE")
        year_range = df.select(
            F.min("year").alias("minimum_year"),
            F.max("year").alias("maximum_year"),
        ).first()

        print(f"Minimum year: {year_range['minimum_year']}")
        print(f"Maximum year: {year_range['maximum_year']}")

print("\n" + "=" * 80)
print("BRONZE AUDIT COMPLETED")
print("=" * 80)

spark.stop()
