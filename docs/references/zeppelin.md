# Références officielles de l’intégration Zeppelin

- [Interpréteur Spark de Zeppelin 0.12.1](https://zeppelin.incubator.apache.org/docs/0.12.1/interpreter/spark.html) — Spark Standalone, Scala et paramètres de l’interpréteur.
- [Configuration de Zeppelin 0.12.1](https://zeppelin.incubator.apache.org/docs/0.12.1/setup/operation/configuration.html) — mémoire du serveur et chemin des notebooks.
- [Code de chargement des interpréteurs dans Zeppelin 0.12.1](https://github.com/apache/zeppelin/blob/v0.12.1/zeppelin-zengine/src/main/java/org/apache/zeppelin/interpreter/InterpreterSettingManager.java) — priorité des modèles externes.
- [Dockerfile officiel Zeppelin 0.12.1](https://github.com/apache/zeppelin/blob/v0.12.1/scripts/docker/zeppelin/bin/Dockerfile) — identité d’exécution et droits des répertoires.
- [Montages d’images de Docker](https://docs.docker.com/engine/storage/image-mounts/) — sous-répertoires d’image, stockage containerd et lecture seule.
- [Configuration Apache Spark 3.5.1](https://archive.apache.org/dist/spark/docs/3.5.1/configuration.html) — mémoire et résolution réseau du driver en mode client.
- [SparkContext dans Spark 3.5.1](https://archive.apache.org/dist/spark/docs/3.5.1/api/scala/org/apache/spark/SparkContext.html) — distribution des dépendances aux tâches avec `addJar`.
- [Soumission d’applications Spark 3.5.1](https://archive.apache.org/dist/spark/docs/3.5.1/submitting-applications.html) — mode client et distribution des JAR avec `--jars`.
- [Export de conteneur Docker](https://docs.docker.com/reference/cli/docker/container/export/) — lecture en flux du système de fichiers du conteneur.
- [Spark NLP 5.5.3](https://github.com/JohnSnowLabs/spark-nlp/releases/tag/5.5.3) — version de la dépendance utilisée dans Zeppelin.
- [Paramètres avancés de Spark NLP](https://sparknlp.org/docs/en/advanced_settings) — cache des modèles préentraînés.
- [Checkpoint FinBERT de Spark NLP](https://sparknlp.org/2022/04/11/bert_embeddings_finbert_pretrain_yiyanghkust_en_3_0.html) — identifiant et configuration du checkpoint anglais.
- [Yang, Uy et Huang, FinBERT](https://arxiv.org/abs/2006.08097) — préentraînement sur les communications financières.
