
"""Independent verification of the Gold season_overview table.

DuckDB recomputes the season indicators from raw Bronze CSV files
and compares them with the Gold Parquet table produced by Spark.
"""

import sys
from datetime import datetime

import duckdb


BRONZE_DIR = "verification_data/bronze"
GOLD_DIR = "verification_data/gold/season_overview"

FIRST_SEASON = 1950
LAST_SEASON = 2025

METRICS = [
    "races",
    "entries",
    "drivers",
    "constructors",
    "winning_drivers",
    "winning_constructors",
]

con = duckdb.connect()

print("=" * 88)
print("FORMULA 1 - INDEPENDENT VERIFICATION WITH DUCKDB")
print("=" * 88)
print(f"DuckDB version: {duckdb.__version__}")
print(f"Run at: {datetime.now():%Y-%m-%d %H:%M:%S}")
print(f"Raw source: {BRONZE_DIR} (Bronze CSV)")
print(f"Spark result: {GOLD_DIR} (Gold Parquet)")


# 1. Read raw Bronze CSV files and clean values in SQL.

con.execute(f"""
    CREATE VIEW raw_races AS
    SELECT
        TRY_CAST(TRIM(season) AS INTEGER) AS season
    FROM read_csv(
        '{BRONZE_DIR}/f1_races.csv',
        header = true,
        all_varchar = true
    )
    WHERE TRY_CAST(TRIM(season) AS INTEGER)
        BETWEEN {FIRST_SEASON} AND {LAST_SEASON}
""")

con.execute(f"""
    CREATE VIEW raw_results AS
    SELECT
        TRY_CAST(TRIM(season) AS INTEGER) AS season,

        CASE
            WHEN TRIM(driver_id) IN ('', chr(92) || 'N')
            THEN NULL
            ELSE TRIM(driver_id)
        END AS driver_id,

        CASE
            WHEN TRIM(constructor_id) IN ('', chr(92) || 'N')
            THEN NULL
            ELSE TRIM(constructor_id)
        END AS constructor_id,

        TRY_CAST(TRIM(position) AS INTEGER) AS position

    FROM read_csv(
        '{BRONZE_DIR}/f1_results.csv',
        header = true,
        all_varchar = true
    )
    WHERE TRY_CAST(TRIM(season) AS INTEGER)
        BETWEEN {FIRST_SEASON} AND {LAST_SEASON}
""")


# 2. Recompute the six indicators with DuckDB.

con.execute("""
    CREATE VIEW duckdb_overview AS

    WITH calendar AS (
        SELECT
            season,
            COUNT(*) AS races
        FROM raw_races
        GROUP BY season
    ),

    grid AS (
        SELECT
            season,
            COUNT(*) AS entries,
            COUNT(DISTINCT driver_id) AS drivers,
            COUNT(DISTINCT constructor_id) AS constructors
        FROM raw_results
        GROUP BY season
    ),

    winners AS (
        SELECT
            season,
            COUNT(DISTINCT driver_id) AS winning_drivers,
            COUNT(DISTINCT constructor_id) AS winning_constructors
        FROM raw_results
        WHERE position = 1
        GROUP BY season
    )

    SELECT
        c.season,
        c.races,
        g.entries,
        g.drivers,
        g.constructors,
        COALESCE(w.winning_drivers, 0) AS winning_drivers,
        COALESCE(w.winning_constructors, 0) AS winning_constructors

    FROM calendar c
    LEFT JOIN grid g USING (season)
    LEFT JOIN winners w USING (season)
""")


# 3. Read Spark Gold Parquet.

con.execute(f"""
    CREATE VIEW spark_gold AS
    SELECT *
    FROM read_parquet('{GOLD_DIR}/*.parquet')
""")


# 4. Compare DuckDB and Spark season by season.

diff_conditions = " OR ".join(
    f"d.{metric} IS DISTINCT FROM s.{metric}"
    for metric in METRICS
)

mismatches = con.execute(f"""
    SELECT
        COALESCE(d.season, s.season) AS season,
        {", ".join(
            f"d.{metric} AS duckdb_{metric}, "
            f"s.{metric} AS spark_{metric}"
            for metric in METRICS
        )}
    FROM duckdb_overview d
    FULL OUTER JOIN spark_gold s
        ON d.season = s.season
    WHERE
        d.season IS NULL
        OR s.season IS NULL
        OR {diff_conditions}
    ORDER BY season
""").fetchall()

duck_rows = con.execute(
    "SELECT COUNT(*) FROM duckdb_overview"
).fetchone()[0]

spark_rows = con.execute(
    "SELECT COUNT(*) FROM spark_gold"
).fetchone()[0]


# 5. Compare total indicators.

print("\n--- TOTALS (DuckDB on raw CSV vs Spark Gold) ---")

for metric in METRICS:
    duck_total, spark_total = con.execute(f"""
        SELECT
            (SELECT SUM({metric}) FROM duckdb_overview),
            (SELECT SUM({metric}) FROM spark_gold)
    """).fetchone()

    status = "PASS" if duck_total == spark_total else "CHECK"

    print(
        f"{metric:<22} | "
        f"DuckDB: {duck_total:>8,} | "
        f"Spark: {spark_total:>8,} | {status}"
    )


# 6. Spot checks.

print("\n--- SPOT CHECKS (DuckDB) ---")
print("season | " + " | ".join(METRICS))

for row in con.execute(f"""
    SELECT season, {", ".join(METRICS)}
    FROM duckdb_overview
    WHERE season IN (1950, 1988, 2020, 2023, 2025)
    ORDER BY season
""").fetchall():
    print(" | ".join(str(value) for value in row))


# 7. Final verification result.

print("\n--- RESULT ---")
print(f"Seasons computed by DuckDB: {duck_rows}")
print(f"Seasons in Spark Gold:      {spark_rows}")
print(f"Seasons with a difference:  {len(mismatches)}")

for row in mismatches:
    print("MISMATCH:", row)

if (
    duck_rows == spark_rows == LAST_SEASON - FIRST_SEASON + 1
    and not mismatches
):
    print(
        "\nVERIFICATION PASSED: "
        "DuckDB (raw CSV) and Spark (Gold) give identical results"
    )
    sys.exit(0)

print("\nVERIFICATION FAILED: see the differences above")
sys.exit(1)
