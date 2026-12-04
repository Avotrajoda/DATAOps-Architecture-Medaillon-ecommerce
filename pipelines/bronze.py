from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, current_date, lit

spark = SparkSession.builder \
    .appName("BronzeIngestion") \
    .getOrCreate()

RAW_PATH = Path("data/raw")
BRONZE_PATH = Path("data/bronze")

files = list(RAW_PATH.glob("*.csv"))

if not files:
    raise FileNotFoundError("Aucun fichier CSV")

for file in files:
    reader = spark.read \
        .option("header", True) \
        .option("inferSchema", False)

    if "order_reviews" in file.name:
        reader = reader \
            .option("multiLine", True) \
            .option("escape", '"')

    df = reader.csv(str(file))

    df = df.withColumn(
        "ingestion_timestamp",
        current_timestamp()
    ).withColumn(
        "ingestion_date",
        current_date()
    ).withColumn(
        "source_file",
        lit(file.name)
    )

    output = BRONZE_PATH / file.stem

    df.write \
        .mode("overwrite") \
        .parquet(str(output))

    print(f"Ingestion : {file.name}")
    print(f"Nombre de lignes : {df.count()}")

spark.stop()