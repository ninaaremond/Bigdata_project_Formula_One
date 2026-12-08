import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = os.environ.get("KUBERNETES_NAMESPACE", "user-n-remondelli-ece")
SILVER_PATH = f"s3a://{BUCKET}/formula1/silver"
GOLD_PATH = f"s3a://{BUCKET}/formula1/gold"
OUTPUT_PATH = f"{GOLD_PATH}/season_overview"

FIRST_SEASON = 1950
LAST_SEASON = 2025


spark = (
    SparkSession.builder
    .appName("Formula1-Gold-Season-Overview")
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

spark.sparkContext.setLogLevel("ERROR")


def print_separator(character="=", width=88):
    """Print a visual separator."""
    print(character * width)


def print_section(title):
    """Print a clearly separated section heading."""
    print(f"\n--- {title} ---")


def read_silver_table(table_name):
    """Read one Silver Parquet table."""
    return spark.read.parquet(f"{SILVER_PATH}/{table_name}")


def print_check(name, expected, actual):
    """Print one validation line with PASS / CHECK."""
    status = "PASS" if expected == actual else "CHECK"
    print(f"{name:<40} | expected: {expected:>8,} | actual: {actual:>8,} | {status}")


print_separator()
print("FORMULA 1 - GOLD TABLE 1: SEASON OVERVIEW")
print_separator()
print(f"Silver source: {SILVER_PATH}")
print(f"Gold destination: {OUTPUT_PATH}")

# 1. Read the Silver tables needed for this Gold table.
races = read_silver_table("races")
results = read_silver_table("results")
circuits = read_silver_table("circuits")

# 2. Calendar per season: number of races, circuits and host countries.
calendar = (
    races
    .join(circuits.select("circuit_id", "country"), "circuit_id", "left")
    .groupBy("season")
    .agg(
        F.count("*").alias("races"),
        F.countDistinct("circuit_id").alias("circuits"),
        F.countDistinct("country").alias("host_countries"),
    )
)

# 3. Grid per season: number of race entries, drivers and constructors.
grid = (
    results
    .groupBy("season")
    .agg(
        F.count("*").alias("entries"),
        F.countDistinct("driver_id").alias("drivers"),
        F.countDistinct("constructor_id").alias("constructors"),
    )
)

# 4. Competitiveness per season: how many different winners.
winners = (
    results
    .filter(F.col("position") == 1)
    .groupBy("season")
    .agg(
        F.countDistinct("driver_id").alias("winning_drivers"),
        F.countDistinct("constructor_id").alias("winning_constructors"),
    )
)

# 5. Join everything into one row per season.
season_overview = (
    calendar
    .join(grid, "season", "left")
    .join(winners, "season", "left")
    .withColumn("decade", (F.floor(F.col("season") / 10) * 10).cast("int"))
    .withColumn(
        "entries_per_race",
        F.round(F.col("entries") / F.col("races"), 1),
    )
    .select(
        "season",
        "decade",
        "races",
        "circuits",
        "host_countries",
        "entries",
        "entries_per_race",
        "drivers",
        "constructors",
        "winning_drivers",
        "winning_constructors",
    )
    .orderBy("season")
)

print_section("SCHEMA")
season_overview.printSchema()

print_section("SEASON OVERVIEW (ALL SEASONS)")
season_overview.show(100, truncate=False)

# 6. Quality checks before writing.
print_section("QUALITY CHECKS")

totals = season_overview.agg(
    F.sum("races").alias("races"),
    F.sum("entries").alias("entries"),
).first()

print_check(
    "Seasons (one row per season)",
    LAST_SEASON - FIRST_SEASON + 1,
    season_overview.count(),
)
print_check(
    "Duplicated seasons",
    0,
    season_overview.groupBy("season").count().filter(F.col("count") > 1).count(),
)
print_check("Total races = Silver races", races.count(), totals["races"])
print_check("Total entries = Silver results", results.count(), totals["entries"])

null_counts = season_overview.agg(
    *[F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in season_overview.columns]
).first().asDict()
print_check("Columns containing NULL values", 0, sum(1 for v in null_counts.values() if v > 0))

# 7. Write the Gold table (small table -> one Parquet file).
print_section("WRITING GOLD TABLE")
season_overview.coalesce(1).write.mode("overwrite").parquet(OUTPUT_PATH)

written_rows = spark.read.parquet(OUTPUT_PATH).count()
print(f"Destination: {OUTPUT_PATH}")
print(f"Rows written (re-read from S3): {written_rows:,}")

print_separator()
print("GOLD TABLE season_overview COMPLETED")
print_separator()

spark.stop()
