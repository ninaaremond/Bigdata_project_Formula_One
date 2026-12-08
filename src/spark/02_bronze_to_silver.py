import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = os.environ.get("KUBERNETES_NAMESPACE", "user-n-remondelli-ece")
BRONZE_PATH = f"s3a://{BUCKET}/formula1/bronze"
SILVER_PATH = f"s3a://{BUCKET}/formula1/silver"

TABLE_FILES = {
    "circuits": "f1_circuits.csv",
    "constructors": "f1_constructors.csv",
    "constructor_standings": "f1_constructor_standings.csv",
    "driver_standings": "f1_driver_standings.csv",
    "drivers": "f1_drivers.csv",
    "qualifying": "f1_qualifying.csv",
    "races": "f1_races.csv",
    "results": "f1_results.csv",
}

PRIMARY_KEYS = {
    "circuits": ["circuit_id"],
    "constructors": ["constructor_id"],
    "drivers": ["driver_id"],
    "races": ["season", "round"],
    "constructor_standings": ["season", "constructor_id"],
    "driver_standings": ["season", "driver_id"],
}


spark = (
    SparkSession.builder
    .appName("Formula1-Bronze-to-Silver")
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

# Keep Spark logs out of the evidence file as much as possible.
spark.sparkContext.setLogLevel("ERROR")


def print_separator(character="=", width=88):
    """Print a visual separator."""
    print(character * width)


def print_section(title):
    """Print a clearly separated section heading."""
    print(f"\n--- {title} ---")


def read_bronze_table(filename):
    """Read a Bronze CSV file and normalize missing string values."""
    dataframe = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{BRONZE_PATH}/{filename}")
    )

    for column_name, data_type in dataframe.dtypes:
        if data_type == "string":
            dataframe = dataframe.withColumn(
                column_name,
                F.when(
                    F.trim(F.col(column_name)).isin("", r"\N"),
                    F.lit(None),
                ).otherwise(F.trim(F.col(column_name))),
            )

    return dataframe


def apply_season_filter(table_name, dataframe):
    """Apply the historical period relevant to each table."""
    if table_name in ("races", "results", "driver_standings"):
        return dataframe.filter(F.col("season").between(1950, 2025))

    if table_name == "qualifying":
        return dataframe.filter(F.col("season").between(1994, 2025))

    if table_name == "constructor_standings":
        return dataframe.filter(F.col("season").between(1958, 2025))

    return dataframe


def count_duplicate_keys(dataframe, key_columns):
    """Count rows belonging to duplicated key groups."""
    return (
        dataframe.groupBy(*key_columns)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )


def count_unmatched_rows(source_df, reference_df, join_columns):
    """Count source rows with no matching key in the reference table."""
    reference_keys = reference_df.select(*join_columns).distinct()

    return source_df.join(
        reference_keys,
        join_columns,
        "left_anti",
    ).count()


def print_key_quality_checks(tables):
    """Display duplicate-key checks for tables with declared primary keys."""
    print_section("PRIMARY-KEY DUPLICATE CHECKS")

    all_checks_passed = True

    for table_name, key_columns in PRIMARY_KEYS.items():
        duplicate_count = count_duplicate_keys(
            tables[table_name],
            key_columns,
        )
        status = "PASS" if duplicate_count == 0 else "CHECK"

        print(
            f"{table_name:<26} | "
            f"Keys: {', '.join(key_columns):<32} | "
            f"Duplicate groups: {duplicate_count:>8,} | {status}"
        )

        if duplicate_count > 0:
            all_checks_passed = False

    print(
        "Primary-key checks:",
        "ALL PASSED" if all_checks_passed else "SOME CHECKS REQUIRE ATTENTION",
    )


def print_foreign_key_checks(tables):
    """Display referential-integrity checks between fact and reference tables."""
    print_section("FOREIGN-KEY CONSISTENCY CHECKS")

    checks = [
        (
            "Results -> races",
            tables["results"],
            tables["races"],
            ["season", "round"],
        ),
        (
            "Qualifying -> races",
            tables["qualifying"],
            tables["races"],
            ["season", "round"],
        ),
        (
            "Races -> circuits",
            tables["races"],
            tables["circuits"],
            ["circuit_id"],
        ),
        (
            "Results -> constructors",
            tables["results"],
            tables["constructors"],
            ["constructor_id"],
        ),
        (
            "Results -> drivers",
            tables["results"],
            tables["drivers"],
            ["driver_id"],
        ),
    ]

    all_checks_passed = True

    for check_name, source_df, reference_df, join_columns in checks:
        unmatched_count = count_unmatched_rows(
            source_df,
            reference_df,
            join_columns,
        )
        status = "PASS" if unmatched_count == 0 else "CHECK"

        print(
            f"{check_name:<26} | "
            f"Unmatched rows: {unmatched_count:>8,} | {status}"
        )

        if unmatched_count > 0:
            all_checks_passed = False

    print(
        "Foreign-key checks:",
        "ALL PASSED" if all_checks_passed else "SOME CHECKS REQUIRE ATTENTION",
    )


print_separator()
print("FORMULA 1 - BRONZE TO SILVER TRANSFORMATION")
print_separator()
print(f"Bronze source: {BRONZE_PATH}")
print(f"Silver destination: {SILVER_PATH}")
print(f"Tables to process: {len(TABLE_FILES)}")
print("Missing-value cleanup: empty strings and '\\N' are converted to NULL")
print("Output format: Parquet")

# Read, clean and filter the Bronze tables.
tables = {}
transformation_summary = {}

print_section("READING AND TRANSFORMING BRONZE TABLES")

for table_name, filename in TABLE_FILES.items():
    print(f"\nProcessing table: {table_name}")
    print(f"Source file: {filename}")

    raw_dataframe = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{BRONZE_PATH}/{filename}")
    )

    bronze_row_count = raw_dataframe.count()
    cleaned_dataframe = read_bronze_table(filename)
    filtered_dataframe = apply_season_filter(
        table_name,
        cleaned_dataframe,
    )
    silver_row_count = filtered_dataframe.count()
    excluded_row_count = bronze_row_count - silver_row_count

    tables[table_name] = filtered_dataframe
    transformation_summary[table_name] = {
        "bronze_rows": bronze_row_count,
        "silver_rows": silver_row_count,
        "excluded_rows": excluded_row_count,
        "columns": len(filtered_dataframe.columns),
    }

    print(f"Rows in Bronze: {bronze_row_count:,}")
    print(f"Rows after cleaning and filtering: {silver_row_count:,}")
    print(f"Rows excluded by season filters: {excluded_row_count:,}")
    print(f"Number of columns: {len(filtered_dataframe.columns)}")

    if table_name in ("races", "results", "driver_standings"):
        print("Season filter: 1950-2025")
    elif table_name == "qualifying":
        print("Season filter: 1994-2025")
    elif table_name == "constructor_standings":
        print("Season filter: 1958-2025")
    else:
        print("Season filter: none")

# Display the resulting table schemas.
print_separator()
print("SILVER TABLE SCHEMAS")
print_separator()

for table_name, dataframe in tables.items():
    print(f"\nTable: {table_name}")
    dataframe.printSchema()

# Run data-quality checks on the transformed data.
print_separator()
print("DATA QUALITY VALIDATION")
print_separator()

print_key_quality_checks(tables)
print_foreign_key_checks(tables)

# Write all transformed tables to the Silver layer.
print_separator()
print("WRITING SILVER TABLES")
print_separator()

write_summary = {}

for table_name, dataframe in tables.items():
    output_path = f"{SILVER_PATH}/{table_name}"
    row_count = transformation_summary[table_name]["silver_rows"]

    (
        dataframe.write
        .mode("overwrite")
        .parquet(output_path)
    )

    write_summary[table_name] = {
        "rows_written": row_count,
        "output_path": output_path,
    }

    print(f"\nTable: {table_name}")
    print(f"Rows written: {row_count:,}")
    print("Output format: Parquet")
    print(f"Destination: {output_path}")
    print("Write status: COMPLETED")

# Print a compact final summary for the evidence file.
print_separator()
print("TRANSFORMATION SUMMARY")
print_separator()

print(
    f"{'TABLE':<26} | {'BRONZE ROWS':>14} | "
    f"{'SILVER ROWS':>14} | {'EXCLUDED':>12}"
)
print("-" * 76)

for table_name, summary in transformation_summary.items():
    print(
        f"{table_name:<26} | "
        f"{summary['bronze_rows']:>14,} | "
        f"{summary['silver_rows']:>14,} | "
        f"{summary['excluded_rows']:>12,}"
    )

total_bronze_rows = sum(
    item["bronze_rows"] for item in transformation_summary.values()
)
total_silver_rows = sum(
    item["silver_rows"] for item in transformation_summary.values()
)
total_excluded_rows = sum(
    item["excluded_rows"] for item in transformation_summary.values()
)

print("-" * 76)
print(
    f"{'TOTAL':<26} | "
    f"{total_bronze_rows:>14,} | "
    f"{total_silver_rows:>14,} | "
    f"{total_excluded_rows:>12,}"
)

print_separator()
print("BRONZE TO SILVER TRANSFORMATION COMPLETED")
print(f"Tables written: {len(write_summary)} / {len(TABLE_FILES)}")
print(f"Total Silver rows: {total_silver_rows:,}")
print_separator()

spark.stop()
