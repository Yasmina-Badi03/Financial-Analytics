# Références officielles des producers Kafka

- [Module CSV de Python 3.11](https://docs.python.org/3.11/library/csv.html) — lecture incrémentale, conservation des cellules textuelles et suivi des lignes physiques.

- [Confluent Kafka 2.16.2 sur PyPI](https://pypi.org/project/confluent-kafka/2.16.2/) — Python 3.11, wheels Linux et compatibilité avec les brokers.
- [Guide Python de Confluent](https://docs.confluent.io/kafka-clients/python/current/index.html) — publication, `poll()`, confirmations et `flush()`.
- [Paramètres de librdkafka](https://docs.confluent.io/platform/current/clients/librdkafka/html/md_CONFIGURATION.html) — idempotence, délais de livraison et de reconnexion, et capacité de la file.
- [Configuration des topics Kafka 3.7](https://kafka.apache.org/37/configuration/topic-level-configs/) et [configuration du broker Kafka 3.7](https://kafka.apache.org/37/configuration/broker-configs/) — limites de taille des lots d’enregistrements.
- [Profils Docker Compose](https://docs.docker.com/compose/how-tos/profiles/) et [ordre de démarrage](https://docs.docker.com/compose/how-tos/startup-order/) — activation des profils et conditions de disponibilité des dépendances.

- [Spark 3.5.1 — intégration Kafka](https://archive.apache.org/dist/spark/docs/3.5.1/structured-streaming-kafka-integration.html) et [guide Structured Streaming](https://archive.apache.org/dist/spark/docs/3.5.1/structured-streaming-programming-guide.html) — connecteur Scala 2.12, offsets, déclencheurs et sortie de fichiers.
