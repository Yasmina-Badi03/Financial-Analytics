#!/bin/bash

# Arrêter le script en cas d'erreur.
set -e

# Définir l'adresse du broker Kafka.
BOOTSTRAP_SERVER="kafka:9092"
KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh"

# Créer le topic des données boursières.
$KAFKA_TOPICS \
    --bootstrap-server "$BOOTSTRAP_SERVER" \
    --create \
    --if-not-exists \
    --topic market-data \
    --partitions 3 \
    --replication-factor 1

# Créer le topic des actualités financières.
$KAFKA_TOPICS \
    --bootstrap-server "$BOOTSTRAP_SERVER" \
    --create \
    --if-not-exists \
    --topic financial-news \
    --partitions 3 \
    --replication-factor 1

# Afficher les topics disponibles.
echo "Available Kafka topics:"

$KAFKA_TOPICS \
    --bootstrap-server "$BOOTSTRAP_SERVER" \
    --list






    