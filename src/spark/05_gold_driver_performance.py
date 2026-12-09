import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


BUCKET = os.environ.get("KUBERNETES_NAMESPACE", "user-n-remondelli-ece")
SILVER_PATH = f"s3a://{BUCKET}/formula1/silver"
GOLD_PATH = f"s3a://{BUCKET}/formula1/gold"
OUTPUT_PATH = f"{GOLD_PATH}/driver_performance"

FIRST_SEASON = 1950
LAST_SEASON = 2025
FIRST_QUALIFYING_SEASON = 1994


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
    """Print a visual separator, following the Season Overview script."""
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
    print(f"{name:<48} | expected: {expected:>10,} | actual: {actual:>10,} | {status}")


def percentage(numerator, denominator):
    """Return a percentage, or NULL when the denominator is zero."""
    return F.when(
        denominator > 0,
        F.round(numerator / denominator * 100, 2),
    )


def count_duplicate_groups(dataframe, keys):
    """Count duplicated groups for the expected table grain."""
    return dataframe.groupBy(*keys).count().filter(F.col("count") > 1).count()


print_separator()
print("FORMULA 1 - GOLD TABLE 2: DRIVER PERFORMANCE")
print_separator()
print(f"Silver source: {SILVER_PATH}")
print(f"Gold destination: {OUTPUT_PATH}")

# 1. Read the Silver tables required for driver-season performance.
results = read_silver_table("results").filter(
    F.col("season").between(FIRST_SEASON, LAST_SEASON)
)
drivers = read_silver_table("drivers").select(
    "driver_id",
    F.concat_ws(" ", "given_name", "family_name").alias("driver_name"),
    "nationality",
)
standings = read_silver_table("driver_standings").filter(
    F.col("season").between(FIRST_SEASON, LAST_SEASON)
)
qualifying = read_silver_table("qualifying").filter(
    F.col("season").between(FIRST_QUALIFYING_SEASON, LAST_SEASON)
)

# Prefer the source's classified finishing order when it is available.
finish_column = "positionOrder" if "positionOrder" in results.columns else "position"
finish_position = F.col(finish_column).cast("double")
status = F.lower(F.trim(F.coalesce(F.col("status"), F.lit(""))))

# A classified finish includes drivers who completed the race or were classified
# despite being one or more laps behind. Pre-start outcomes and disqualifications
# are not counted as DNFs in this table.
is_classified = (status == "finished") | status.rlike(r"^\+\d+\s+laps?$")
pre_start_statuses = [
    "did not start",
    "did not qualify",
    "did not prequalify",
    "withdrawn",
    "not started",
    "dns",
    "dnq",
]
is_pre_start = status.isin(*pre_start_statuses)
is_disqualified = status.contains("disqual")

# 2. Aggregate race results at driver-season grain.
driver_race = (
    results
    .withColumn("finish_position", finish_position)
    .withColumn(
        "is_classified_finish",
        F.when(is_classified, 1).otherwise(0),
    )
    .withColumn(
        "is_dnf",
        F.when(
            (~is_classified) & (~is_pre_start) & (~is_disqualified),
            1,
        ).otherwise(0),
    )
    .groupBy("season", "driver_id")
    .agg(
        F.count("*").alias("race_participations"),
        F.sum(F.when(F.col("finish_position") == 1, 1).otherwise(0)).alias("race_wins"),
        F.sum(F.when(F.col("finish_position").between(1, 3), 1).otherwise(0)).alias("podiums"),
        F.sum(
            F.when(F.col("finish_position").between(1, 10), 1).otherwise(0)
        ).alias("top_10_finishes"),
        F.sum("is_classified_finish").alias("classified_finishes"),
        F.sum("is_dnf").alias("dnfs"),
        F.sum(F.coalesce(F.col("points").cast("double"), F.lit(0.0))).alias("race_points"),
        F.avg("finish_position").alias("average_finish_position"),
        F.min("finish_position").alias("best_finish_position"),
    )
)

# 3. Count actual qualifying pole positions. The qualifying dataset starts in
# 1994, so pole_positions is NULL before 1994 rather than incorrectly reporting 0.
pole_positions = (
    qualifying
    .filter(F.col("position").cast("int") == 1)
    .groupBy("season", "driver_id")
    .agg(F.count("*").alias("pole_positions"))
)

# 4. Attach official final championship standings and driver reference data.
# The Silver validation checks (season, driver_id) as a unique standings key.
championship = standings.select(
    "season",
    "driver_id",
    F.col("position").cast("int").alias("championship_position"),
    F.col("points").cast("double").alias("championship_points"),
    F.col("wins").cast("int").alias("official_championship_wins"),
)

# 5. Build the driver-season Gold table and calculate performance indicators.
driver_performance = (
    driver_race
    .join(pole_positions, ["season", "driver_id"], "left")
    .join(championship, ["season", "driver_id"], "left")
    .join(drivers, "driver_id", "left")
    .withColumn("decade", (F.floor(F.col("season") / 10) * 10).cast("int"))
    .withColumn(
        "qualifying_data_available",
        F.col("season") >= FIRST_QUALIFYING_SEASON,
    )
    .withColumn(
        "pole_positions",
        F.when(
            F.col("qualifying_data_available"),
            F.coalesce(F.col("pole_positions"), F.lit(0)),
        ).otherwise(F.lit(None).cast("long")),
    )
    .withColumn("win_rate_pct", percentage(F.col("race_wins"), F.col("race_participations")))
    .withColumn("podium_rate_pct", percentage(F.col("podiums"), F.col("race_participations")))
    .withColumn("dnf_rate_pct", percentage(F.col("dnfs"), F.col("race_participations")))
    .withColumn("points_per_race", F.round(F.col("race_points") / F.col("race_participations"), 3))
    .withColumn(
        "finish_rate_pct",
        percentage(F.col("classified_finishes"), F.col("race_participations")),
    )
    .withColumn("is_driver_champion", F.when(F.col("championship_position") == 1, 1).otherwise(0))
    .withColumn(
        "season_race_win_rank",
        F.dense_rank().over(
            Window.partitionBy("season").orderBy(
                F.desc("race_wins"), F.desc("podiums"), F.asc("driver_id")
            )
        ),
    )
)

# 6. Add year-to-year evolution metrics to the same table. The comparison is
# with the driver's previous observed participation season. The previous season
# and year gap are retained so gaps in a driver's career are explicit.
driver_window = Window.partitionBy("driver_id").orderBy("season")
driver_performance = (
    driver_performance
    .withColumn("previous_participation_season", F.lag("season").over(driver_window))
    .withColumn("previous_win_rate_pct", F.lag("win_rate_pct").over(driver_window))
    .withColumn("previous_podium_rate_pct", F.lag("podium_rate_pct").over(driver_window))
    .withColumn("previous_points_per_race", F.lag("points_per_race").over(driver_window))
    .withColumn(
        "previous_championship_position",
        F.lag("championship_position").over(driver_window),
    )
    .withColumn(
        "previous_average_finish_position",
        F.lag("average_finish_position").over(driver_window),
    )
    .withColumn(
        "years_since_previous_participation",
        F.col("season") - F.col("previous_participation_season"),
    )
    .withColumn(
        "win_rate_change_pp",
        F.round(F.col("win_rate_pct") - F.col("previous_win_rate_pct"), 2),
    )
    .withColumn(
        "podium_rate_change_pp",
        F.round(F.col("podium_rate_pct") - F.col("previous_podium_rate_pct"), 2),
    )
    .withColumn(
        "points_per_race_change",
        F.round(F.col("points_per_race") - F.col("previous_points_per_race"), 3),
    )
    .withColumn(
        "championship_position_change",
        F.col("championship_position") - F.col("previous_championship_position"),
    )
    .withColumn(
        "average_finish_position_change",
        F.round(
            F.col("average_finish_position") - F.col("previous_average_finish_position"),
            2,
        ),
    )
    .select(
        "season",
        "decade",
        "driver_id",
        "driver_name",
        "nationality",
        "race_participations",
        "race_wins",
        "win_rate_pct",
        "podiums",
        "podium_rate_pct",
        "top_10_finishes",
        "pole_positions",
        "qualifying_data_available",
        "classified_finishes",
        "dnfs",
        "dnf_rate_pct",
        "finish_rate_pct",
        "race_points",
        "points_per_race",
        "average_finish_position",
        "best_finish_position",
        "championship_position",
        "championship_points",
        "official_championship_wins",
        "is_driver_champion",
        "season_race_win_rank",
        "previous_participation_season",
        "years_since_previous_participation",
        "previous_win_rate_pct",
        "win_rate_change_pp",
        "previous_podium_rate_pct",
        "podium_rate_change_pp",
        "previous_points_per_race",
        "points_per_race_change",
        "previous_championship_position",
        "championship_position_change",
        "previous_average_finish_position",
        "average_finish_position_change",
    )
    .orderBy("season", "championship_position", "driver_id")
)

print_section("SCHEMA")
driver_performance.printSchema()

print_section("DRIVER-SEASON PERFORMANCE SAMPLE")
driver_performance.show(50, truncate=False)

print_section("PERFORMANCE EVOLUTION SAMPLE")
(
    driver_performance
    .filter(F.col("previous_participation_season").isNotNull())
    .select(
        "driver_name",
        "season",
        "previous_participation_season",
        "years_since_previous_participation",
        "win_rate_change_pp",
        "podium_rate_change_pp",
        "points_per_race_change",
        "championship_position_change",
    )
    .show(30, truncate=False)
)

# 7. Quality checks before writing the single Gold table.
print_section("QUALITY CHECKS")
expected_pairs = results.select("season", "driver_id").distinct().count()
actual_pairs = driver_performance.count()
entry_total = driver_performance.agg(F.sum("race_participations")).first()[0]

print_check("Rows = distinct season-driver pairs", expected_pairs, actual_pairs)
print_check(
    "Duplicated season-driver groups",
    0,
    count_duplicate_groups(
        driver_performance, ["season", "driver_id"]
    ),
)
print_check("Race participations preserved", results.count(), entry_total)

invalid_rates = driver_performance.filter(
    (F.col("win_rate_pct") < 0) | (F.col("win_rate_pct") > 100)
    | (F.col("podium_rate_pct") < 0) | (F.col("podium_rate_pct") > 100)
    | (F.col("dnf_rate_pct") < 0) | (F.col("dnf_rate_pct") > 100)
    | (F.col("finish_rate_pct") < 0) | (F.col("finish_rate_pct") > 100)
).count()
print_check("Invalid percentage metrics", 0, invalid_rates)
print_check(
    "Rows with missing driver reference",
    0,
    driver_performance.filter(F.col("driver_name").isNull()).count(),
)
print(
    "Rows with previous observed season:",
    driver_performance.filter(F.col("previous_participation_season").isNotNull()).count(),
)
print(
    "Pole positions recorded (1994-2025):",
    driver_performance.agg(F.sum("pole_positions")).first()[0],
)

# 8. Write and re-read one Parquet Gold table, following script 04's pattern.
print_section("WRITING GOLD TABLE")
driver_performance.coalesce(1).write.mode("overwrite").parquet(OUTPUT_PATH)

persisted = spark.read.parquet(OUTPUT_PATH)
written_rows = persisted.count()
print(f"Destination: {OUTPUT_PATH}")
print(f"Rows written (re-read from S3): {written_rows:,}")
print(f"Columns written: {len(persisted.columns)}")
print_check("Rows after write = rows before write", actual_pairs, written_rows)

print_separator()
print("GOLD TABLE driver_performance COMPLETED")
print_separator()

spark.stop()
