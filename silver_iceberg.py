import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

BRONZE_PATH = os.getenv("BRONZE_PATH", "data/bronze/airports")
WAREHOUSE_PATH = os.getenv("WAREHOUSE_PATH", "data/warehouse")
ICEBERG_PACKAGE = os.getenv(
    "ICEBERG_PACKAGE",
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2",
)



def build_spark() -> SparkSession:
    """Inicializa uma sessão Spark com catálogo Iceberg local."""
    return (
        SparkSession.builder.appName("silver-iceberg")
        .config("spark.jars.packages", ICEBERG_PACKAGE)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", WAREHOUSE_PATH)
        .getOrCreate()
    )



def main() -> None:
    """Lê a Bronze, trata schema e grava a Silver em Iceberg."""
    spark = build_spark()

    bronze_df = spark.read.parquet(BRONZE_PATH)

    typed_df = (
        bronze_df
        .withColumn("airport_id", F.col("airport_id").cast("int"))
        .withColumn("latitude", F.col("latitude").cast("double"))
        .withColumn("longitude", F.col("longitude").cast("double"))
        .withColumn("altitude", F.col("altitude").cast("int"))
        .withColumn("timezone", F.col("timezone").cast("double"))
        .withColumn("chunk_number", F.col("chunk_number").cast("int"))
        .withColumn("chunk_position", F.col("chunk_position").cast("int"))
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("bronze_ingestion_time", F.to_timestamp("bronze_ingestion_time"))
    )

    window_spec = Window.partitionBy("airport_id").orderBy(F.col("event_time").desc_nulls_last())
    dedup_df = (
        typed_df
        .withColumn("row_num", F.row_number().over(window_spec))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )

    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.silver")

    dedup_df.writeTo("local.silver.airports").using("iceberg").createOrReplace()

    print("Tabela local.silver.airports criada/atualizada com sucesso.")
    spark.stop()


if __name__ == "__main__":
    main()
