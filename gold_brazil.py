import os

from pyspark.sql import SparkSession, functions as F

WAREHOUSE_PATH = os.getenv("WAREHOUSE_PATH", "data/warehouse")
ICEBERG_PACKAGE = os.getenv(
    "ICEBERG_PACKAGE",
    "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2",
)



def build_spark() -> SparkSession:
    """Inicializa uma sessão Spark com catálogo Iceberg local."""
    return (
        SparkSession.builder.appName("gold-brazil")
        .config("spark.jars.packages", ICEBERG_PACKAGE)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.local.type", "hadoop")
        .config("spark.sql.catalog.local.warehouse", WAREHOUSE_PATH)
        .getOrCreate()
    )



def main() -> None:
    """Lê a Silver, filtra aeroportos do Brasil e grava a Gold em Iceberg."""
    spark = build_spark()

    silver_df = spark.read.table("local.silver.airports")
    gold_df = silver_df.filter(F.col("country") == "Brazil")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.gold")
    gold_df.writeTo("local.gold.airports_br").using("iceberg").createOrReplace()

    print("Tabela local.gold.airports_br criada/atualizada com sucesso.")
    spark.stop()


if __name__ == "__main__":
    main()
