
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = os.environ.get("KUBERNETES_NAMESPACE", "user-n-remondelli-ece")
BRONZE = f"s3a://{BUCKET}/formula1/bronze"
SILVER = f"s3a://{BUCKET}/formula1/silver"

spark = (
    SparkSession.builder
    .appName("Formula1-Bronze-to-Silver")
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
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(f"{BRONZE}/{filename}")
    )

    # Nettoyage des chaînes vides et des marqueurs de valeur manquante.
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


tables = {
    "circuits": read_bronze("f1_circuits.csv"),
    "constructors": read_bronze("f1_constructors.csv"),
    "constructor_standings": read_bronze("f1_constructor_standings.csv"),
    "driver_standings": read_bronze("f1_driver_standings.csv"),
    "drivers": read_bronze("f1_drivers.csv"),
    "qualifying": read_bronze("f1_qualifying.csv"),
    "races": read_bronze("f1_races.csv"),
    "results": read_bronze("f1_results.csv"),
}

# Période principale : 1950–2025 inclus.
tables["races"] = tables["races"].filter(
    F.col("season").between(1950, 2025)
)
tables["results"] = tables["results"].filter(
    F.col("season").between(1950, 2025)
)
tables["driver_standings"] = tables["driver_standings"].filter(
    F.col("season").between(1950, 2025)
)

# Les qualifications ne sont disponibles qu'à partir de 1994.
tables["qualifying"] = tables["qualifying"].filter(
    F.col("season").between(1994, 2025)
)

# Le championnat constructeurs existe à partir de 1958.
tables["constructor_standings"] = tables["constructor_standings"].filter(
    F.col("season").between(1958, 2025)
)

# Vérification des clés des tables de référence et des faits.
key_checks = {
    "circuits": ["circuit_id"],
    "constructors": ["constructor_id"],
    "drivers": ["driver_id"],
    "races": ["season", "round"],
    "constructor_standings": ["season", "constructor_id"],
    "driver_standings": ["season", "driver_id"],
}

for table_name, keys in key_checks.items():
    df = tables[table_name]
    duplicate_count = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    print(f"{table_name}: {duplicate_count} doublon(s) sur {keys}")

# Vérification des clés étrangères des tables de faits.
race_keys = tables["races"].select("season", "round").distinct()
constructor_keys = tables["constructors"].select("constructor_id").distinct()
driver_keys = tables["drivers"].select("driver_id").distinct()
circuit_keys = tables["circuits"].select("circuit_id").distinct()

print(
    "Résultats sans course correspondante :",
    tables["results"].join(
        race_keys, ["season", "round"], "left_anti"
    ).count()
)

print(
    "Qualifications sans course correspondante :",
    tables["qualifying"].join(
        race_keys, ["season", "round"], "left_anti"
    ).count()
)

print(
    "Courses sans circuit correspondant :",
    tables["races"].join(
        circuit_keys, "circuit_id", "left_anti"
    ).count()
)

print(
    "Résultats sans constructeur correspondant :",
    tables["results"].join(
        constructor_keys, "constructor_id", "left_anti"
    ).count()
)

print(
    "Résultats sans pilote correspondant :",
    tables["results"].join(
        driver_keys, "driver_id", "left_anti"
    ).count()
)

# Écriture des 8 tables Silver en Parquet.
for table_name, df in tables.items():
    output_path = f"{SILVER}/{table_name}"

    (
        df.write
        .mode("overwrite")
        .parquet(output_path)
    )

    print(
        f"Silver/{table_name} : {df.count()} lignes écrites "
        f"dans {output_path}"
    )

print("Transformation Bronze -> Silver terminée.")
spark.stop()
