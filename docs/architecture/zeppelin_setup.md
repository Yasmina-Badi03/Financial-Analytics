# Zeppelin 0.12.1 avec Spark Standalone et HDFS

## Configuration

Le service `zeppelin` lance le conteneur `financial-zeppelin` dans le profil `ml`, sur `financial-network`. L’interface est publiée sur `127.0.0.1:8082`. Le volume nommé `zeppelin-notebooks` persiste les notebooks sous `/opt/zeppelin/notebook`. Les notebooks de projet qui doivent être versionnés peuvent être exportés vers `notebooks/zeppelin/`.

Zeppelin monte le sous-répertoire `opt/spark` de l’image locale `apache/spark:3.5.1` à l’emplacement `/opt/spark`. Le montage `type: image` avec `image.subpath` est en lecture seule et réutilise les couches de l’image. Il requiert le stockage d’images containerd et les versions Docker Engine et Compose qui prennent en charge ces montages. Sa source et l’image Zeppelin doivent déjà exister localement.

Le [modèle d’interpréteur](../../docker/zeppelin/interpreter-setting.json) initialise le groupe `spark` avec l’interpréteur Scala. Le driver reste dans Zeppelin en mode `client`. Il s’annonce sous le nom `zeppelin` sur le réseau Compose et transmet les tâches au cluster `spark://spark-master:7077`. Le driver lit les XML existants via `HADOOP_CONF_DIR=/opt/hadoop/conf`, monté en lecture seule. `core-site.xml` donne `hdfs://namenode:9000` comme système de fichiers par défaut.

Le serveur Zeppelin est limité à un heap de 512 Mio (256 Mio au démarrage), le driver Spark à 1 Gio, et l’application à un exécuteur de 768 Mio sur un cœur. La limite du conteneur Zeppelin est de 2 560 Mio pour laisser de la marge aux deux JVM. Le Worker existant exécute l’exécuteur dans son propre conteneur. Le choix de Scala réutilise Spark ML sans faire intervenir les versions Python différentes du serveur et du Worker.

## Permissions et difficultés rencontrées

- L’image Zeppelin exécute son serveur avec l’UID 1000 et prépare ses répertoires de travail, dont `notebook`, `conf` et `logs`, en `root:root` avec droits d’écriture pour le groupe 0. Compose explicite `1000:0`. Le volume des notes est initialisé depuis le répertoire de l’image à sa première création. Le modèle versionné est monté dans `interpreter/spark/`. Zeppelin peut écrire sa configuration d’exécution dans `conf/`.
- Les métadonnées du conteneur Spark existant ont confirmé les modes `0755` de `spark-submit` et `spark-class`, et `0644` du script d’environnement et du JAR Spark ML. Spark peut stocker ses fichiers temporaires hors de `SPARK_HOME`. Vérifier les droits effectifs et le lancement du script après le démarrage.
- Spark partage les profils `ml` et `ingestion`. HDFS est dans `ingestion`. Le lancement cible les services Zeppelin et HDFS et laisse Compose activer leurs dépendances Spark. La topologie actuelle de Kafka et des producers reste hors de ce lancement.
- Si le montage échoue, relever d’abord le message d’erreur, les versions de Docker, le stockage d’images containerd, la présence de l’image locale et le sous-chemin. Si le conteneur démarre, vérifier ensuite les droits et les journaux de l’interpréteur. L’évaluation d’une solution de repli dépendra de ce diagnostic.

## Résultats validés

La configuration a été contrôlée sous Docker Engine 29.4.0 (API 1.54) avec le stockage d’images containerd et Docker Compose v5.1.2. La validation statique couvre les profils `ml` et `ingestion`, le montage d’image Spark et le volume des notebooks.

Le binôme a confirmé le succès des tests d’intégration [Zeppelin–Spark](../../tests/integration/zeppelin_spark.scala) et [Zeppelin–HDFS](../../tests/integration/zeppelin_hdfs.scala), ainsi que la persistance du notebook. Les six captures listées ci-dessous sont présentes localement. Les critères chiffrés du protocole restent détaillés dans les scripts.

```powershell
# Vérifier le modèle Compose sans démarrer les services.
docker compose --env-file .env.example --profile ml --profile ingestion config --no-env-resolution --quiet
```

## Reproduire le démarrage et les tests

```powershell
# Démarrer les services ciblés et consulter leur état et les journaux Zeppelin.
docker compose --env-file .env.example --profile ml --profile ingestion up -d --no-build --pull never --no-recreate namenode datanode zeppelin
docker compose --env-file .env.example --profile ml --profile ingestion ps -a namenode datanode spark-master spark-worker zeppelin
docker compose --env-file .env.example --profile ml --profile ingestion logs --tail 80 zeppelin
```

La commande de démarrage utilise les images présentes. Pour vérifier les droits et le contenu du montage avec l’utilisateur effectif du service, exécuter :

```powershell
# Vérifier les permissions et la distribution Spark visibles par l’utilisateur effectif.
docker compose --env-file .env.example --profile ml exec zeppelin sh -ec 'id; test -x /opt/spark/bin/spark-submit; test -r /opt/spark/jars/spark-mllib_2.12-3.5.1.jar; test -r /opt/hadoop/conf/core-site.xml; test -w /opt/zeppelin/notebook; test -w /opt/zeppelin/conf; /opt/spark/bin/spark-submit --version'
```

1. Ouvrir `http://127.0.0.1:8082` et créer une note avec le groupe `spark`. Dans un premier paragraphe commençant par `%spark`, coller le [test Spark](../../tests/integration/zeppelin_spark.scala). Le résultat attendu est Spark 3.5.1, Scala 2.12, un exécuteur distinct du driver, une somme de 6 et le chargement d’un estimateur Spark ML. L’application doit apparaître dans le Master à `http://127.0.0.1:8080`. Relever l’utilisateur HDFS affiché par le test.
2. Confirmer qu’un DataNode apparaît dans l’interface HDFS à `http://127.0.0.1:9870`. Si le répertoire de test `/financial-zeppelin-smoke` est absent, le créer une seule fois avec l’administration HDFS et en attribuer la propriété à l’utilisateur affiché par le test Spark. Commandes ci-dessous. Si le répertoire existe déjà, vérifier ses droits avant de l’utiliser.
3. Dans un second paragraphe `%spark`, coller le [test HDFS](../../tests/integration/zeppelin_hdfs.scala). Le résultat attendu est l’écriture Parquet puis la relecture des trois identifiants dans un sous-répertoire HDFS unique.
4. Enregistrer la note et, après les deux tests, arrêter puis redémarrer le seul service Zeppelin avec `docker compose --env-file .env.example --profile ml restart zeppelin`. Vérifier que la note est encore présente.

```powershell
# Créer le répertoire HDFS dédié seulement lors de la première préparation.
$zeppelinHdfsUser = Read-Host 'Utilisateur HDFS affiché par le test Spark'
docker compose --env-file .env.example --profile ingestion exec namenode /opt/hadoop/bin/hdfs dfs -mkdir /financial-zeppelin-smoke
if ($LASTEXITCODE -eq 0) {
    docker compose --env-file .env.example --profile ingestion exec namenode /opt/hadoop/bin/hdfs dfs -chown $zeppelinHdfsUser /financial-zeppelin-smoke
}
```

## Captures de validation

Dans le tableau, les chemins sont relatifs à `docs/captures/`. Les six fichiers sont dans `docs/captures/06_Zeppelin/` et sont ignorés par Git.

| Fichier | Étape illustrée |
| --- | --- |
| `06_Zeppelin/01_zeppelin_installation.png` | Image locale `apache/zeppelin:0.12.1` dans Docker Desktop ou dans la liste des images. |
| `06_Zeppelin/02_zeppelin_configuration.png` | Réglages du service et de l’interpréteur Spark, dont le montage Spark, le master et les ressources. |
| `06_Zeppelin/03_zeppelin_running.png` | Service Zeppelin démarré et port 8082 dans l’état Compose. |
| `06_Zeppelin/04_zeppelin_interface.png` | Interface Zeppelin ouverte avec le notebook de validation. |
| `06_Zeppelin/05_zeppelin_spark_integration.png` | Résultat du paragraphe Scala avec le master, l’exécuteur et la somme. |
| `06_Zeppelin/06_zeppelin_hdfs_integration.png` | Chemin HDFS et trois lignes Parquet relues dans le notebook. |

Pour la vidéo, montrer brièvement la note Scala, l’exécuteur sur le cluster et la relecture Parquet. Ces résultats serviront également de preuves pour le tutoriel. [Références officielles](../references/zeppelin.md)
