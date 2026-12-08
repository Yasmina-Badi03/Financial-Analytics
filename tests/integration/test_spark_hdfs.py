# Importer SparkSession.
from pyspark.sql import SparkSession

# Initialiser une application Spark.
spark = SparkSession.builder \
    .appName("Spark-HDFS Integration Test") \
    .getOrCreate()

# Créer des données boursières fictives pour le test.
df = spark.createDataFrame(
    [("AAPL", 230.0), ("MSFT", 420.0), ("TSLA", 250.0)],
    ["symbol", "close"]
)

# Définir le chemin temporaire dans HDFS.
path = "hdfs://namenode:9000/datalake/test_spark"

# Écrire les données au format Parquet.
df.write.mode("overwrite").parquet(path)

# Relire et afficher les données depuis HDFS.
spark.read.parquet(path).show()

# Arrêter la session Spark.
spark.stop()