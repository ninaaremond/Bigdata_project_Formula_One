import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = os.environ.get("KUBERNETES_NAMESPACE", "user-n-remondelli-ece")
SILVER_PATH = f"s3a://{BUCKET}/formula1/silver"
GOLD_PATH = f"s3a://{BUCKET}/formula1/gold"
OUTPUT_PATH = f"{GOLD_PATH}/driver_performance"

FIRST_SEASON = 1950
LAST_SEASON = 2025


spark = (
    SparkSession.builder
    .appName("Formula1-Gold-Driver-Performance")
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
    print(character * width)


def print_section(title):
    print(f"\n--- {title} ---")


def read_silver_table(table_name):
    return spark.read.parquet(f"{SILVER_PATH}/{table_name}")


def print_check(name, expected, actual):
    status = "PASS" if expected == actual else "CHECK"
    print(f"{name:<40} | expected: {expected:>8,} | actual: {actual:>8,} | {status}")


print_separator()
print("FORMULA 1 - GOLD TABLE 2: DRIVER PERFORMANCE")
print_separator()
print(f"Silver source: {SILVER_PATH}")
print(f"Gold destination: {OUTPUT_PATH}")

# 1. Read the Silver tables needed for driver performance.
results = read_silver_table("results").filter(
    F.col("season").between(FIRST_SEASON, LAST_SEASON)
)
driver_standings = read_silver_table("driver_standings").filter(
    F.col("season").between(FIRST_SEASON, LAST_SEASON)
)
drivers = read_silver_table("drivers")

# 2. Aggregate race-level performance for each driver and season.
race_performance = (
    results
    .groupBy("season", "driver_id")
    .agg(
        F.count("*").alias("races_entered"),
        F.countDistinct(
            F.when(F.col("position") == 1, F.struct("season", "round"))
        ).alias("race_wins"),
        F.countDistinct(
            F.when(F.col("position").between(1, 3), F.struct("season", "round"))
        ).alias("podiums"),
        F.sum("points").alias("race_points"),
        F.avg("position").alias("average_finish_position"),
        F.countDistinct(
            F.when(F.col("position") == 1, F.col("round"))
        ).alias("winning_races"),
    )
)

# 3. Retrieve the official final championship position and points.
# The Silver driver_standings table has one row per season and driver.
championship = (
    driver_standings
    .select(
        "season",
        "driver_id",
        F.col("position").alias("championship_position"),
        F.col("points").alias("championship_points"),
        F.col("wins").alias("championship_recorded_wins"),
    )
    .withColumn(
        "is_driver_champion",
        F.when(F.col("championship_position") == 1, 1).otherwise(0),
    )
)

# 4. Add driver names and nationalities.
driver_reference = drivers.select(
    "driver_id",
    F.concat_ws(" ", "given_name", "family_name").alias("driver_name"),
    F.col("nationality").alias("driver_nationality"),
)

driver_performance = (
    race_performance
    .join(championship, ["season", "driver_id"], "left")
    .join(driver_reference, "driver_id", "left")
    .withColumn("decade", (F.floor(F.col("season") / 10) * 10).cast("int"))
    .withColumn("championship_points", F.coalesce(F.col("championship_points"), F.lit(0.0)))
    .withColumn("championship_position", F.col("championship_position"))
    .withColumn("is_driver_champion", F.coalesce(F.col("is_driver_champion"), F.lit(0)))
    .select(
        "season",
        "decade",
        "driver_id",
        "driver_name",
        "driver_nationality",
        "races_entered",
        "race_wins",
        "podiums",
        "race_points",
        "average_finish_position",
        "championship_position",
        "championship_points",
        "is_driver_champion",
    )
    .orderBy("season", "championship_position", "driver_name")
)

print_section("SCHEMA")
driver_performance.printSchema()

print_section("DRIVER PERFORMANCE (SAMPLE)")
driver_performance.show(50, truncate=False)

# 5. Quality checks before writing.
print_section("QUALITY CHECKS")
print_check(
    "Rows = distinct season-driver pairs",
    results.select("season", "driver_id").distinct().count(),
    driver_performance.count(),
)
print_check(
    "Duplicated season-driver keys",
    0,
    driver_performance.groupBy("season", "driver_id").count().filter(F.col("count") > 1).count(),
)
print_check(
    "Race entries = Silver result rows",
    results.count(),
    driver_performance.agg(F.sum("races_entered")).first()[0],
)
print_check(
    "Rows without driver reference",
    0,
    driver_performance.filter(F.col("driver_name").isNull()).count(),
)

null_counts = driver_performance.agg(
    *[F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in driver_performance.columns]
).first().asDict()
print_check(
    "Columns containing NULL values",
    0,
    sum(1 for value in null_counts.values() if value > 0),
)

# 6. Write the Gold table and verify the persisted output.
print_section("WRITING GOLD TABLE")
driver_performance.coalesce(1).write.mode("overwrite").parquet(OUTPUT_PATH)
written_rows = spark.read.parquet(OUTPUT_PATH).count()
print(f"Destination: {OUTPUT_PATH}")
print(f"Rows written (re-read from S3): {written_rows:,}")

print_separator()
print("GOLD TABLE driver_performance COMPLETED")
print_separator()
spark.stop()
