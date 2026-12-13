# Importer SparkSession.
from pyspark.sql import SparkSession

# Initialiser la session Spark.
spark = SparkSession.builder \
    .appName("Spark-Kafka Integration Test") \
    .getOrCreate()

# Réduire les messages de journalisation.
spark.sparkContext.setLogLevel("WARN")

# Consommer les messages Kafka avec Structured Streaming.
df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "test-spark-kafka") \
    .option("startingOffsets", "earliest") \
    .load()

# Convertir les messages binaires en texte.
messages = df.selectExpr("CAST(value AS STRING) AS message")

# Afficher les messages disponibles puis terminer le traitement.
query = messages.writeStream \
    .format("console") \
    .outputMode("append") \
    .trigger(availableNow=True) \
    .start()

# Attendre la fin du traitement.
query.awaitTermination()

# Arrêter la session Spark.
spark.stop()