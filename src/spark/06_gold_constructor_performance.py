import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BUCKET = os.environ.get("KUBERNETES_NAMESPACE", "user-n-remondelli-ece")
SILVER_PATH = f"s3a://{BUCKET}/formula1/silver"
GOLD_PATH = f"s3a://{BUCKET}/formula1/gold"
OUTPUT_PATH = f"{GOLD_PATH}/constructor_performance"

FIRST_SEASON = 1958
LAST_SEASON = 2025


spark = (
    SparkSession.builder
    .appName("Formula1-Gold-Constructor-Performance")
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
print("FORMULA 1 - GOLD TABLE 3: CONSTRUCTOR PERFORMANCE")
print_separator()
print(f"Silver source: {SILVER_PATH}")
print(f"Gold destination: {OUTPUT_PATH}")

# 1. Read the Silver tables. Official constructor standings start in 1958.
results = read_silver_table("results").filter(
    F.col("season").between(FIRST_SEASON, LAST_SEASON)
)
constructor_standings = read_silver_table("constructor_standings").filter(
    F.col("season").between(FIRST_SEASON, LAST_SEASON)
)
constructors = read_silver_table("constructors")

# 2. Aggregate race-level performance for each constructor and season.
race_performance = (
    results
    .groupBy("season", "constructor_id")
    .agg(
        F.count("*").alias("race_entries"),
        F.countDistinct(
            F.when(F.col("position") == 1, F.struct("season", "round"))
        ).alias("race_wins"),
        F.countDistinct(
            F.when(F.col("position").between(1, 3), F.struct("season", "round"))
        ).alias("podiums"),
        F.sum("points").alias("race_points"),
        F.avg("position").alias("average_finish_position"),
    )
)

# 3. Retrieve official final constructor championship results.
championship = (
    constructor_standings
    .select(
        "season",
        "constructor_id",
        F.col("position").alias("championship_position"),
        F.col("points").alias("championship_points"),
        F.col("wins").alias("championship_recorded_wins"),
    )
    .withColumn(
        "is_constructor_champion",
        F.when(F.col("championship_position") == 1, 1).otherwise(0),
    )
)

# 4. Add constructor names and nationalities.
constructor_reference = constructors.select(
    "constructor_id",
    F.col("name").alias("constructor_name"),
    F.col("nationality").alias("constructor_nationality"),
)

constructor_performance = (
    race_performance
    .join(championship, ["season", "constructor_id"], "left")
    .join(constructor_reference, "constructor_id", "left")
    .withColumn("decade", (F.floor(F.col("season") / 10) * 10).cast("int"))
    .withColumn(
        "championship_points",
        F.coalesce(F.col("championship_points"), F.lit(0.0)),
    )
    .withColumn(
        "is_constructor_champion",
        F.coalesce(F.col("is_constructor_champion"), F.lit(0)),
    )
    .select(
        "season",
        "decade",
        "constructor_id",
        "constructor_name",
        "constructor_nationality",
        "race_entries",
        "race_wins",
        "podiums",
        "race_points",
        "average_finish_position",
        "championship_position",
        "championship_points",
        "is_constructor_champion",
    )
    .orderBy("season", "championship_position", "constructor_name")
)

# 5. Calculate championship points share within each season.
season_points = constructor_performance.groupBy("season").agg(
    F.sum("championship_points").alias("season_total_constructor_points")
)
constructor_performance = (
    constructor_performance
    .join(season_points, "season", "left")
    .withColumn(
        "championship_points_share_pct",
        F.when(
            F.col("season_total_constructor_points") > 0,
            F.round(
                F.col("championship_points")
                / F.col("season_total_constructor_points") * 100,
                2,
            ),
        ),
    )
    .drop("season_total_constructor_points")
    .select(
        "season", "decade", "constructor_id", "constructor_name",
        "constructor_nationality", "race_entries", "race_wins", "podiums",
        "race_points", "average_finish_position", "championship_position",
        "championship_points", "championship_points_share_pct",
        "is_constructor_champion",
    )
    .orderBy("season", "championship_position", "constructor_name")
)

print_section("SCHEMA")
constructor_performance.printSchema()

print_section("CONSTRUCTOR PERFORMANCE (SAMPLE)")
constructor_performance.show(50, truncate=False)

# 6. Quality checks before writing.
print_section("QUALITY CHECKS")
print_check(
    "Rows = distinct season-constructor pairs",
    results.select("season", "constructor_id").distinct().count(),
    constructor_performance.count(),
)
print_check(
    "Duplicated season-constructor keys",
    0,
    constructor_performance.groupBy("season", "constructor_id")
    .count()
    .filter(F.col("count") > 1)
    .count(),
)
print_check(
    "Race entries = Silver result rows",
    results.count(),
    constructor_performance.agg(F.sum("race_entries")).first()[0],
)
print_check(
    "Rows without constructor reference",
    0,
    constructor_performance.filter(F.col("constructor_name").isNull()).count(),
)

null_counts = constructor_performance.agg(
    *[F.count(F.when(F.col(c).isNull(), 1)).alias(c) for c in constructor_performance.columns]
).first().asDict()
print_check(
    "Columns containing NULL values",
    0,
    sum(1 for value in null_counts.values() if value > 0),
)

# 7. Write the Gold table and verify the persisted output.
print_section("WRITING GOLD TABLE")
constructor_performance.coalesce(1).write.mode("overwrite").parquet(OUTPUT_PATH)
written_rows = spark.read.parquet(OUTPUT_PATH).count()
print(f"Destination: {OUTPUT_PATH}")
print(f"Rows written (re-read from S3): {written_rows:,}")

print_separator()
print("GOLD TABLE constructor_performance COMPLETED")
print_separator()
spark.stop()
