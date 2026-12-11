"""Copier les messages Kafka et leur provenance vers Bronze sur HDFS."""

import argparse
import json

TABLES = {"market-data": "market_data", "financial-news": "financial_news"}
DEFAULT_ROOT = "hdfs://namenode:9000/datalake/final"


def start_stream(spark, topic, table, args, offsets):
    from pyspark.sql import functions as F

    # Lire les offsets du checkpoint ou, au premier démarrage, ceux demandés.
    first_offsets = json.dumps({topic: offsets[topic]}) if offsets else "earliest"
    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", first_offsets)
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", args.max_offsets_per_trigger)
        .load()
    )

    # Garder les octets originaux et exposer les champs techniques sans filtrer les messages.
    json_text = F.col("value").cast("string")
    raw_payload = F.get_json_object(json_text, "$.raw_payload")
    bronze = messages.select(
        "topic", "partition", "offset",
        F.col("key").alias("kafka_key"),
        F.col("value").alias("kafka_value"),
        F.col("timestamp").alias("kafka_timestamp"),
        raw_payload.alias("raw_payload"),
        raw_payload.isNotNull().alias("raw_payload_extracted"),
        *[F.get_json_object(json_text, f"$.{name}").alias(name) for name in (
            "source", "source_file", "source_line", "source_uri", "source_revision", "source_record"
        )],
        F.current_timestamp().alias("bronze_ingested_at"),
        F.current_date().alias("ingestion_date"),
    )

    # Écrire en append, avec une destination et un checkpoint stables pour chaque topic.
    root = args.root.rstrip("/")
    writer = (
        bronze.writeStream.queryName(f"bronze_{table}").format("parquet")
        .outputMode("append")
        .option("path", f"{root}/bronze/{table}")
        .option("checkpointLocation", f"{root}/checkpoints/bronze/{table}")
        .option("compression", "snappy")
        .partitionBy("ingestion_date")
    )
    if args.available_now:
        return writer.trigger(availableNow=True).start()
    return writer.trigger(processingTime="30 seconds").start()


def main(argv=None):
    # Choisir un mode d'exécution et, pour un pilote, isoler les chemins et les offsets.
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="kafka:9092")
    parser.add_argument("--root", default=DEFAULT_ROOT, help="Racine HDFS du contexte (défaut : %(default)s).")
    parser.add_argument("--available-now", action="store_true")
    parser.add_argument("--max-offsets-per-trigger", type=int, default=1000)
    parser.add_argument("--start-offsets", nargs="+", metavar="TOPIC:PARTITION:OFFSET")
    args = parser.parse_args(argv)
    if not args.root.startswith("hdfs://"):
        parser.error("--root doit être une URI hdfs://.")
    if args.max_offsets_per_trigger < 1:
        parser.error("--max-offsets-per-trigger doit être positif.")

    # Accepter la sortie de kafka-get-offsets.sh comme point de départ du pilote.
    offsets = {}
    for entry in args.start_offsets or []:
        try:
            topic, partition, offset = entry.split(":")
            if topic not in TABLES or int(partition) < 0 or int(offset) < 0:
                raise ValueError
        except ValueError:
            parser.error(f"Offset de démarrage invalide : {entry}")
        partitions = offsets.setdefault(topic, {})
        if str(int(partition)) in partitions:
            parser.error(f"Partition répétée : {topic}:{partition}")
        partitions[str(int(partition))] = int(offset)
    if offsets and set(offsets) != set(TABLES):
        parser.error("--start-offsets doit couvrir les deux topics et toutes leurs partitions.")

    # Partager la session Spark et faire remonter les échecs des requêtes au processus.
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("Kafka vers Bronze").config(
        "spark.sql.session.timeZone", "UTC"
    ).getOrCreate()
    queries = []
    try:
        for topic, table in TABLES.items():
            queries.append(start_stream(spark, topic, table, args, offsets))
        spark.streams.awaitAnyTermination()
        if args.available_now:
            for query in queries:
                query.awaitTermination()
    finally:
        try:
            for query in queries:
                if query.isActive:
                    query.stop()
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
