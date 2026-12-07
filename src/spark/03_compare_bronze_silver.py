
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = os.environ.get("KUBERNETES_NAMESPACE", "user-n-remondelli-ece")
BRONZE = f"s3a://{BUCKET}/formula1/bronze"
SILVER = f"s3a://{BUCKET}/formula1/silver"

spark = (
    SparkSession.builder
    .appName("Formula1-Compare-Bronze-Silver")
    .master("local[*]")
    .config(
        "spark.hadoop.fs.s3a.endpoint",
        "https://" + os.environ["AWS_S3_ENDPOINT"].rstrip("/")
    )
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider"
    )
    .config("spark.hadoop.fs.s3a.connection.timeout", "10000")
    .config("spark.hadoop.fs.s3a.connection.establish.timeout", "5000")
    .config("spark.hadoop.fs.s3a.attempts.maximum", "1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


def read_bronze(filename):
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{BRONZE}/{filename}")
    )


def clean_strings(df):
    for name, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(
                name,
                F.when(
                    F.trim(F.col(name)).isin("", r"\N"),
                    F.lit(None)
                ).otherwise(F.trim(F.col(name)))
            )
    return df


def apply_period_filter(table_name, df):
    if table_name in ["races", "results", "driver_standings"]:
        return df.filter(F.col("season").between(1950, 2025))

    if table_name == "qualifying":
        return df.filter(F.col("season").between(1994, 2025))

    if table_name == "constructor_standings":
        return df.filter(F.col("season").between(1958, 2025))

    return df


def missing_values(df):
    """Compte les valeurs nulles par colonne."""
    expressions = [
        F.count(F.when(F.col(c).isNull(), 1)).alias(c)
        for c in df.columns
    ]
    return df.agg(*expressions).first().asDict()


def marker_values(df):
    """Compte les chaînes vides et les marqueurs \\N avant nettoyage."""
    expressions = []

    for name, dtype in df.dtypes:
        if dtype == "string":
            expressions.append(
                F.count(
                    F.when(
                        F.trim(F.col(name)).isin("", r"\N"), 1
                    )
                ).alias(name)
            )

    if not expressions:
        return {}

    return df.agg(*expressions).first().asDict()


def comparable(df):
    """Convertit les colonnes en chaînes pour comparer les valeurs."""
    return df.select([
        F.col(c).cast("string").alias(c)
        for c in df.columns
    ])


tables = [
    "circuits",
    "constructors",
    "constructor_standings",
    "driver_standings",
    "drivers",
    "qualifying",
    "races",
    "results",
]

print("\n========== COMPARAISON BRONZE / SILVER ==========\n")

for table in tables:
    print(f"\n{'=' * 60}")
    print(f"TABLE : {table}")
    print(f"{'=' * 60}")

    filename = f"f1_{table}.csv"

    # Lecture Bronze et mesures avant nettoyage.
    bronze_raw = read_bronze(filename)
    bronze_count = bronze_raw.count()
    bronze_nulls = missing_values(bronze_raw)
    bronze_markers = marker_values(bronze_raw)

    # Reconstitution des transformations prévues pour Silver.
    bronze_expected = clean_strings(bronze_raw)
    bronze_expected = apply_period_filter(table, bronze_expected)

    expected_count = bronze_expected.count()

    # Lecture Silver.
    silver = spark.read.parquet(f"{SILVER}/{table}")
    silver_count = silver.count()
    silver_nulls = missing_values(silver)

    print("\n--- VOLUMES ---")
    print(f"Bronze avant filtre : {bronze_count}")
    print(f"Bronze après nettoyage et filtre : {expected_count}")
    print(f"Silver : {silver_count}")
    print(f"Écart Silver - attendu : {silver_count - expected_count}")
    print(f"Lignes écartées par le filtre : {bronze_count - expected_count}")

    # Comparaison des colonnes et des types.
    print("\n--- SCHÉMAS ---")

    bronze_schema = {
        name: dtype for name, dtype in bronze_raw.dtypes
    }
    silver_schema = {
        name: dtype for name, dtype in silver.dtypes
    }

    print("Colonnes Bronze :", bronze_raw.columns)
    print("Colonnes Silver :", silver.columns)

    if bronze_schema == silver_schema:
        print("Schémas identiques : OUI")
    else:
        print("Schémas identiques : NON")
        print("Types Bronze :", bronze_schema)
        print("Types Silver :", silver_schema)

    # Comparaison du contenu, après les transformations prévues.
    print("\n--- FIDÉLITÉ DES DONNÉES ---")

    if set(bronze_expected.columns) != set(silver.columns):
        print("Comparaison impossible : colonnes différentes.")
    else:
        # Même ordre de colonnes et même représentation pour les deux côtés.
        columns = sorted(bronze_expected.columns)

        bronze_compare = comparable(
            bronze_expected.select(columns)
        )
        silver_compare = comparable(
            silver.select(columns)
        )

        only_bronze = bronze_compare.exceptAll(silver_compare).count()
        only_silver = silver_compare.exceptAll(bronze_compare).count()

        print(f"Lignes attendues absentes de Silver : {only_bronze}")
        print(f"Lignes Silver absentes de Bronze attendu : {only_silver}")

        if only_bronze == 0 and only_silver == 0:
            print("Contenu identique après nettoyage et filtrage : OUI")
        else:
            print("Contenu identique après nettoyage et filtrage : NON")

    # Valeurs manquantes.
    print("\n--- VALEURS MANQUANTES ---")

    print("Bronze :")
    for col, count in bronze_nulls.items():
        markers = bronze_markers.get(col, 0)
        if count > 0 or markers > 0:
            print(
                f"  {col}: {count} null(s), "
                f"{markers} chaîne(s) vide(s) ou \\N"
            )

    print("Silver :")
    for col, count in silver_nulls.items():
        if count > 0:
            print(f"  {col}: {count} null(s)")

print("\n========== FIN DE LA COMPARAISON ==========")

spark.stop()
