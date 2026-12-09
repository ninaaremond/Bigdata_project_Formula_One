import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = os.environ.get("KUBERNETES_NAMESPACE", "user-n-remondelli-ece")
SILVER_PATH = f"s3a://{BUCKET}/formula1/silver"
GOLD_PATH = f"s3a://{BUCKET}/formula1/gold"
OUTPUT_PATH = f"{GOLD_PATH}/qualifying_analysis"

FIRST_SEASON = 1994
LAST_SEASON = 2025


spark = (
    SparkSession.builder
    .appName("Formula1-Gold-Qualifying-Analysis")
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
print("FORMULA 1 - GOLD TABLE 4: QUALIFYING ANALYSIS")
print_separator()
print(f"Silver source: {SILVER_PATH}")
print(f"Gold destination: {OUTPUT_PATH}")
print(f"Analysis period: {FIRST_SEASON}-{LAST_SEASON}")

# 1. Read qualifying and race results. Qualifying data starts in 1994.
qualifying = read_silver_table("qualifying").filter(
    F.col("season").between(FIRST_SEASON, LAST_SEASON)
)
results = read_silver_table("results").filter(
    F.col("season").between(FIRST_SEASON, LAST_SEASON)
)
races = read_silver_table("races").select("season", "round", "race_name")
drivers = read_silver_table("drivers").select(
    "driver_id",
    F.concat_ws(" ", "given_name", "family_name").alias("driver_name"),
)
constructors = read_silver_table("constructors").select(
    "constructor_id",
    F.col("name").alias("constructor_name"),
)

# 2. Prepare race-result fields and join on the race and driver identifiers.
race_results = results.select(
    "season",
    "round",
    "driver_id",
    F.col("position").alias("race_position"),
    F.col("grid").alias("starting_grid_position"),
    F.col("points").alias("race_points"),
    F.col("status").alias("race_status"),
)

qualifying_analysis = (
    qualifying
    .join(race_results, ["season", "round", "driver_id"], "left")
    .join(races, ["season", "round"], "left")
    .join(drivers, "driver_id", "left")
    .join(constructors, "constructor_id", "left")
    .withColumn("decade", (F.floor(F.col("season") / 10) * 10).cast("int"))
    .withColumn(
        "position_change",
        F.when(
            F.col("race_position").isNotNull(),
            F.col("position") - F.col("race_position"),
        ),
    )
    .withColumn(
        "positions_gained",
        F.when(F.col("position_change") > 0, F.col("position_change")).otherwise(0),
    )
    .withColumn(
        "positions_lost",
        F.when(F.col("position_change") < 0, -F.col("position_change")).otherwise(0),
    )
    .withColumn(
        "pole_position_to_win",
        F.when((F.col("position") == 1) & (F.col("race_position") == 1), 1).otherwise(0),
    )
    .withColumn(
        "finished_top_10",
        F.when(F.col("race_position").between(1, 10), 1).otherwise(0),
    )
    .select(
        "season", "decade", "round", "race_name", "driver_id", "driver_name",
        "constructor_id", "constructor_name",
        F.col("position").alias("qualifying_position"),
        "starting_grid_position", "race_position", "position_change",
        "positions_gained", "positions_lost", "pole_position_to_win",
        "finished_top_10", "race_points", "race_status", "q1", "q2", "q3",
    )
    .orderBy("season", "round", "qualifying_position")
)

print_section("SCHEMA")
qualifying_analysis.printSchema()

print_section("QUALIFYING VS RACE RESULTS (SAMPLE)")
qualifying_analysis.show(50, truncate=False)

# 3. Display season-level pole conversion as a useful analytical summary.
print_section("POLE POSITION CONVERSION BY SEASON")
pole_conversion = (
    qualifying_analysis
    .filter(F.col("qualifying_position") == 1)
    .groupBy("season")
    .agg(
        F.count("*").alias("pole_positions"),
        F.sum("pole_position_to_win").alias("pole_to_race_wins"),
    )
    .withColumn(
        "pole_conversion_rate_pct",
        F.round(F.col("pole_to_race_wins") / F.col("pole_positions") * 100, 2),
    )
    .orderBy("season")
)
pole_conversion.show(100, truncate=False)

# 4. Quality checks before writing.
print_section("QUALITY CHECKS")
matched_count = qualifying_analysis.filter(F.col("race_position").isNotNull()).count()
unmatched_count = qualifying_analysis.filter(F.col("race_position").isNull()).count()
print_check("Gold rows = qualifying entries", qualifying.count(), qualifying_analysis.count())
print_check(
    "Duplicated season-round-driver keys",
    0,
    qualifying_analysis.groupBy("season", "round", "driver_id")
    .count().filter(F.col("count") > 1).count(),
)
print(f"Qualifying entries matched to a race result: {matched_count:,}")
print(f"Qualifying entries without a race result: {unmatched_count:,}")
print_check("Unmatched qualifying entries", 0, unmatched_count)

# 5. Write the Gold table and verify the persisted output.
print_section("WRITING GOLD TABLE")
qualifying_analysis.coalesce(1).write.mode("overwrite").parquet(OUTPUT_PATH)
written_rows = spark.read.parquet(OUTPUT_PATH).count()
print(f"Destination: {OUTPUT_PATH}")
print(f"Rows written (re-read from S3): {written_rows:,}")

print_separator()
print("GOLD TABLE qualifying_analysis COMPLETED")
print_separator()
spark.stop()
