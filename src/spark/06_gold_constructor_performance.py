import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


BUCKET = os.environ.get("KUBERNETES_NAMESPACE", "user-n-remondelli-ece")
SILVER_PATH = f"s3a://{BUCKET}/formula1/silver"
GOLD_PATH = f"s3a://{BUCKET}/formula1/gold"
OUTPUT_PATH = f"{GOLD_PATH}/constructor_performance"

FIRST_CONSTRUCTOR_SEASON = 1958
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
print("FORMULA 1 - GOLD TABLE 3: CONSTRUCTOR PERFORMANCE")
print_separator()
print(f"Silver source: {SILVER_PATH}")
print(f"Gold destination: {OUTPUT_PATH}")

# 1. Read the Silver tables required for constructor-season performance.
# The constructors' championship starts in 1958.
results = read_silver_table("results").filter(
    F.col("season").between(FIRST_CONSTRUCTOR_SEASON, LAST_SEASON)
)
constructors = read_silver_table("constructors").select(
    "constructor_id",
    F.col("name").alias("constructor_name"),
    F.col("nationality").alias("constructor_nationality"),
)
standings = read_silver_table("constructor_standings").filter(
    F.col("season").between(FIRST_CONSTRUCTOR_SEASON, LAST_SEASON)
)

finish_column = "positionOrder" if "positionOrder" in results.columns else "position"
finish_position = F.col(finish_column).cast("double")

# 2. Aggregate constructor race performance at season-constructor grain.
# race_entries counts car/driver entries; races_entered counts distinct GPs.
race_performance = (
    results
    .withColumn("finish_position", finish_position)
    .groupBy("season", "constructor_id")
    .agg(
        F.count("*").alias("race_entries"),
        F.countDistinct("round").alias("races_entered"),
        F.sum(F.when(F.col("finish_position") == 1, 1).otherwise(0)).alias("race_wins"),
        F.sum(F.when(F.col("finish_position").between(1, 3), 1).otherwise(0)).alias("podiums"),
        F.sum(
            F.when(F.col("finish_position").between(1, 10), 1).otherwise(0)
        ).alias("top_10_finishes"),
        F.sum(F.coalesce(F.col("points").cast("double"), F.lit(0.0))).alias("race_points"),
        F.avg("finish_position").alias("average_finish_position"),
        F.min("finish_position").alias("best_finish_position"),
    )
)

# 3. Attach official final championship standings and constructor metadata.
# The Silver primary-key validation checks (season, constructor_id) uniqueness.
championship = standings.select(
    "season",
    "constructor_id",
    F.col("position").cast("int").alias("championship_position"),
    F.col("points").cast("double").alias("championship_points"),
    F.col("wins").cast("int").alias("official_championship_wins"),
)

constructor_performance = (
    race_performance
    .join(championship, ["season", "constructor_id"], "left")
    .join(constructors, "constructor_id", "left")
    .withColumn("decade", (F.floor(F.col("season") / 10) * 10).cast("int"))
    .withColumn(
        "is_constructor_champion",
        F.when(F.col("championship_position") == 1, 1).otherwise(0),
    )
)

# 4. Calculate season-level competitiveness metrics.
# The points gap is based on official championship standings, not raw race points.
season_totals = (
    constructor_performance
    .groupBy("season")
    .agg(
        F.sum("championship_points").alias("season_championship_points"),
        F.max("championship_points").alias("season_leader_points"),
        F.max(
            F.when(F.col("championship_position") == 1, F.col("championship_points"))
        ).alias("champion_points"),
        F.max(
            F.when(F.col("championship_position") == 2, F.col("championship_points"))
        ).alias("runner_up_points"),
    )
    .withColumn(
        "points_gap_first_second",
        F.round(F.col("champion_points") - F.col("runner_up_points"), 2),
    )
)

constructor_performance = (
    constructor_performance
    .join(season_totals, "season", "left")
    .withColumn(
        "win_rate_pct",
        percentage(F.col("race_wins"), F.col("races_entered")),
    )
    .withColumn(
        "podium_rate_pct",
        percentage(F.col("podiums"), F.col("race_entries")),
    )
    .withColumn(
        "points_per_race",
        F.round(F.col("championship_points") / F.col("races_entered"), 3),
    )
    .withColumn(
        "championship_points_share_pct",
        percentage(F.col("championship_points"), F.col("season_championship_points")),
    )
    .withColumn(
        "constructor_dominance_index",
        F.when(
            F.col("season_leader_points") > 0,
            F.round(F.col("championship_points") / F.col("season_leader_points") * 100, 2),
        ),
    )
    .withColumn(
        "points_gap_to_champion",
        F.round(F.col("champion_points") - F.col("championship_points"), 2),
    )
    .withColumn(
        "season_points_share_rank",
        F.dense_rank().over(
            Window.partitionBy("season").orderBy(
                F.desc("championship_points"), F.asc("constructor_id")
            )
        ),
    )
)

# 5. Calculate decade-level dominance and join it back to the same table.
# This keeps a single Gold output while making decade comparisons queryable.
# The average points share is calculated over seasons in which the constructor
# appears in the championship standings; it is not a sum of raw points across eras.
decade_summary = (
    constructor_performance
    .groupBy("decade", "constructor_id")
    .agg(
        F.sum("race_entries").alias("decade_race_entries"),
        F.sum("races_entered").alias("decade_races_entered"),
        F.sum("race_wins").alias("decade_race_wins"),
        F.sum("podiums").alias("decade_podiums"),
        F.sum("is_constructor_champion").alias("decade_championship_titles"),
        F.avg("championship_points_share_pct").alias("decade_avg_points_share_pct"),
        F.avg("constructor_dominance_index").alias("decade_avg_dominance_index"),
    )
    .withColumn(
        "decade_win_rate_pct",
        percentage(F.col("decade_race_wins"), F.col("decade_races_entered")),
    )
    .withColumn(
        "decade_podium_rate_pct",
        percentage(F.col("decade_podiums"), F.col("decade_race_entries")),
    )
)

decade_leaders = decade_summary.groupBy("decade").agg(
    F.max("decade_avg_points_share_pct").alias("decade_leader_avg_points_share_pct")
)

decade_summary = (
    decade_summary
    .join(decade_leaders, "decade", "left")
    .withColumn(
        "decade_dominance_index",
        F.when(
            F.col("decade_leader_avg_points_share_pct") > 0,
            F.round(
                F.col("decade_avg_points_share_pct")
                / F.col("decade_leader_avg_points_share_pct") * 100,
                2,
            ),
        ),
    )
    .withColumn(
        "decade_dominance_rank",
        F.dense_rank().over(
            Window.partitionBy("decade").orderBy(
                F.desc("decade_avg_points_share_pct"), F.asc("constructor_id")
            )
        ),
    )
    .select(
        "decade",
        "constructor_id",
        "decade_race_entries",
        "decade_races_entered",
        "decade_race_wins",
        "decade_win_rate_pct",
        "decade_podiums",
        "decade_podium_rate_pct",
        "decade_championship_titles",
        "decade_avg_points_share_pct",
        "decade_avg_dominance_index",
        "decade_dominance_index",
        "decade_dominance_rank",
    )
)

constructor_performance = (
    constructor_performance
    .join(decade_summary, ["decade", "constructor_id"], "left")
    .select(
        "season",
        "decade",
        "constructor_id",
        "constructor_name",
        "constructor_nationality",
        "race_entries",
        "races_entered",
        "race_wins",
        "win_rate_pct",
        "podiums",
        "podium_rate_pct",
        "top_10_finishes",
        "race_points",
        "championship_points",
        "points_per_race",
        "average_finish_position",
        "best_finish_position",
        "championship_position",
        "is_constructor_champion",
        "championship_points_share_pct",
        "constructor_dominance_index",
        "season_points_share_rank",
        "champion_points",
        "runner_up_points",
        "points_gap_first_second",
        "points_gap_to_champion",
        "decade_race_entries",
        "decade_races_entered",
        "decade_race_wins",
        "decade_win_rate_pct",
        "decade_podiums",
        "decade_podium_rate_pct",
        "decade_championship_titles",
        "decade_avg_points_share_pct",
        "decade_avg_dominance_index",
        "decade_dominance_index",
        "decade_dominance_rank",
    )
    .orderBy("season", "championship_position", "constructor_id")
)

print_section("SCHEMA")
constructor_performance.printSchema()

print_section("CONSTRUCTOR-SEASON PERFORMANCE SAMPLE")
constructor_performance.show(60, truncate=False)

print_section("DECADE DOMINANCE SAMPLE")
(
    constructor_performance
    .select(
        "decade",
        "constructor_name",
        "decade_championship_titles",
        "decade_avg_points_share_pct",
        "decade_dominance_index",
        "decade_dominance_rank",
    )
    .distinct()
    .orderBy("decade", "decade_dominance_rank")
    .show(60, truncate=False)
)

print_section("SEASON TITLE FIGHT SAMPLE")
(
    constructor_performance
    .select(
        "season",
        "constructor_name",
        "championship_position",
        "championship_points",
        "points_gap_first_second",
    )
    .filter(F.col("championship_position").isin(1, 2))
    .orderBy("season", "championship_position")
    .show(60, truncate=False)
)

# 6. Quality checks before writing the single Gold table.
print_section("QUALITY CHECKS")
expected_pairs = results.select("season", "constructor_id").distinct().count()
actual_pairs = constructor_performance.count()
entry_total = constructor_performance.agg(F.sum("race_entries")).first()[0]

print_check("Rows = distinct season-constructor pairs", expected_pairs, actual_pairs)
print_check(
    "Duplicated season-constructor groups",
    0,
    count_duplicate_groups(
        constructor_performance, ["season", "constructor_id"]
    ),
)
print_check("Race entries preserved", results.count(), entry_total)

invalid_rates = constructor_performance.filter(
    (F.col("win_rate_pct") < 0) | (F.col("win_rate_pct") > 100)
    | (F.col("podium_rate_pct") < 0) | (F.col("podium_rate_pct") > 100)
    | (F.col("decade_win_rate_pct") < 0) | (F.col("decade_win_rate_pct") > 100)
    | (F.col("decade_podium_rate_pct") < 0) | (F.col("decade_podium_rate_pct") > 100)
).count()
print_check("Invalid percentage metrics", 0, invalid_rates)

invalid_dominance = constructor_performance.filter(
    (F.col("constructor_dominance_index") < 0)
    | (F.col("constructor_dominance_index") > 100)
    | (F.col("decade_dominance_index") < 0)
    | (F.col("decade_dominance_index") > 100)
).count()
print_check("Invalid dominance indexes", 0, invalid_dominance)
print_check(
    "Rows with missing constructor reference",
    0,
    constructor_performance.filter(F.col("constructor_name").isNull()).count(),
)
print(
    "Seasons with first-versus-second points gap:",
    constructor_performance
    .filter(F.col("points_gap_first_second").isNotNull())
    .select("season")
    .distinct()
    .count(),
)

# 7. Write and re-read one Parquet Gold table, following script 04's pattern.
print_section("WRITING GOLD TABLE")
constructor_performance.coalesce(1).write.mode("overwrite").parquet(OUTPUT_PATH)

persisted = spark.read.parquet(OUTPUT_PATH)
written_rows = persisted.count()
print(f"Destination: {OUTPUT_PATH}")
print(f"Rows written (re-read from S3): {written_rows:,}")
print(f"Columns written: {len(persisted.columns)}")
print_check("Rows after write = rows before write", actual_pairs, written_rows)

print_separator()
print("GOLD TABLE constructor_performance COMPLETED")
print_separator()

spark.stop()
