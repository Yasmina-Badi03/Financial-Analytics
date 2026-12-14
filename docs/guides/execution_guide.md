# Financial Analytics — Guide d’exécution

Ce guide rassemble les commandes essentielles du parcours Development validé, de Kafka à Kibana. Exécuter les blocs PowerShell dans la même session, depuis la racine du dépôt. Arrêter en cas d’erreur. Les commandes de publication supposent des destinations libres : sur un environnement déjà validé, consulter les résultats plutôt que rejouer les producteurs. Ne pas supprimer les volumes ni les checkpoints.

## 1. Préparation

Installer Git, Python 3.11, Docker Desktop (conteneurs Linux, stockage containerd) et Docker Compose compatible avec les montages `type: image`. Prévoir suffisamment de mémoire et de disque. Les versions utilisées sont Kafka 3.7.2, Hadoop 3.3.6, Spark 3.5.1, Zeppelin 0.12.1, Spark NLP 5.5.3 et ELK 8.17.3.

- Extraire `full_history.zip` dans `datasets/stock_price/full_history/` (un CSV par symbole).
- Placer `all-data.csv` et les fichiers de consensus Financial PhraseBank dans `datasets/sentiment_training/`.
- Les actualités External sont lues à distance à une révision fixe, sans téléchargement intégral. Voir [les sources](../references/data_sources.txt).


```powershell
git clone https://github.com/Yasmina-Badi03/Financial-Analytics.git
cd Financial-Analytics
Copy-Item .env.example .env
 docker compose --env-file .env.example --profile "*" config --quiet
 docker pull python:3.11.9-slim
 docker pull apache/kafka:3.7.2
 docker pull apache/hadoop:3.3.6
 docker pull apache/spark:3.5.1
 docker pull apache/zeppelin:0.12.1
 docker pull docker.elastic.co/elasticsearch/elasticsearch:8.17.3
 docker pull docker.elastic.co/kibana/kibana:8.17.3
 docker compose --env-file .env.example --profile ingestion --profile producers build producers
 docker compose --env-file .env.example --profile ingestion --profile silver build silver
```

Vérifier les codes de sortie de chaque commande avant de continuer. Les images doivent être présentes localement, car certains services interdisent le téléchargement automatique.

## 2. Kafka et Bronze

Le lot Development couvre A, AAL, AAOI, AAP et ABBV, de 2018 à 2019, avec la séance de référence du 29 décembre 2017. Les deux topics historiques doivent être réservés à ce lot pendant la publication et la consommation.

```powershell
# Fixer les profils Compose, la racine, la révision et les cinq symboles validés.
$compose = @('compose', '--env-file', '.env.example', '--profile', 'ingestion', '--profile', 'producers')
$root = 'hdfs://namenode:9000/datalake/development'
$revision = '61ab7ca49a0511401068ed1b2b25185aca744812'
$symbols = @('A', 'AAL', 'AAOI', 'AAP', 'ABBV')

# Démarrer uniquement Kafka, HDFS et Spark à partir des images locales.
docker @compose up -d --no-build --pull never --no-recreate kafka-init namenode datanode spark-master spark-worker
if ($LASTEXITCODE -ne 0) { throw 'Services de développement indisponibles.' }

# Attendre l’initialisation des deux topics Kafka.
docker @compose wait kafka-init
if ($LASTEXITCODE -ne 0) { throw 'Initialisation des topics en échec.' }

# Vérifier l’accès à HDFS avant de contrôler la racine de développement.
docker @compose exec -T namenode /opt/hadoop/bin/hdfs dfs -ls /datalake
if ($LASTEXITCODE -ne 0) { throw 'HDFS indisponible.' }

# S’arrêter si la racine de développement existe déjà. Garder les chemins du pilote.
docker @compose exec -T namenode /opt/hadoop/bin/hdfs dfs -test -e /datalake/development
if ($LASTEXITCODE -ne 1) { throw 'Racine existante ou contrôle HDFS en échec.' }

# Définir le relevé Kafka d’un prochain offset par partition.
function Get-DevelopmentOffsets {
    foreach ($topic in @('market-data', 'financial-news')) {
        # Lire les offsets de fin et vérifier les trois partitions du topic.
        $lines = docker @compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic $topic --time -1
        if ($LASTEXITCODE -ne 0 -or @($lines).Count -ne 3) { throw "Offsets incomplets pour $topic." }
        $lines
    }
}

# Capturer et afficher les six offsets avant toute publication de développement.
$start = @(Get-DevelopmentOffsets)
$start
```

```powershell
# Publier 965 actualités au plus, en limitant la lecture à 10 000 enregistrements source.
docker @compose run --rm --no-deps --pull never producers python -m src.producers.news_producer --revision $revision --symbols @symbols --start-date 2018-01-01 --end-date 2019-12-31 --limit 965 --max-source-records 10000
if ($LASTEXITCODE -ne 0) { throw 'Lot News incomplet : conserver les offsets et le bilan avant tout rejeu.' }

# Publier toutes les séances locales du périmètre, avec la séance de référence.
docker @compose run --rm --no-deps --pull never producers python -m src.producers.market_producer --symbols @symbols --start-date 2017-12-29 --end-date 2019-12-31
if ($LASTEXITCODE -ne 0) { throw 'Lot Market incomplet : conserver les offsets et le bilan avant tout rejeu.' }

# Relever les offsets juste après publication et comparer aux offsets initiaux.
$end = @(Get-DevelopmentOffsets)
Compare-Object $start $end | Format-Table InputObject, SideIndicator
```

```powershell
# Réserver un cœur pour les deux flux et écrire le lot en une passe availableNow.
$spark = @('--master', 'spark://spark-master:7077', '--conf', 'spark.driver.host=spark-master', '--driver-memory', '768m', '--executor-memory', '768m', '--executor-cores', '1', '--total-executor-cores', '1')
$connector = 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1'
docker @compose exec -T spark-master /opt/spark/bin/spark-submit @spark --conf spark.jars.ivy=/tmp/financial-ivy --packages $connector /app/src/streaming/kafka_to_bronze.py --root $root --available-now --start-offsets @start
if ($LASTEXITCODE -ne 0) { throw 'Écriture Bronze en échec.' }

# Afficher les plages Kafka attendues : le dernier offset inclus vaut offset final moins un.
$index = @{}
foreach ($line in $start) {
    $topic, $part, $first = $line -split ':'
    $index["$topic/$part"] = [long]$first
}
foreach ($line in $end) {
    $topic, $part, $next = $line -split ':'
    $first = $index["$topic/$part"]
    if ([long]$next -gt $first) {
        [pscustomobject]@{ Topic = $topic; Partition = $part; Lignes = [long]$next - $first; Premier = $first; Dernier = [long]$next - 1 }
    }
}

# Relire les sorties Parquet et vérifier les offsets, le JSON brut, les symboles et les dates.
$sql = @"
CREATE TEMPORARY VIEW dev_market USING parquet OPTIONS (path '$root/bronze/market_data');
CREATE TEMPORARY VIEW dev_news USING parquet OPTIONS (path '$root/bronze/financial_news');
CREATE TEMPORARY VIEW dev_rows AS SELECT * FROM dev_market UNION ALL SELECT * FROM dev_news;

SELECT topic, ``partition``, COUNT(*) AS lignes, COUNT(DISTINCT ``offset``) AS positions,
       MIN(``offset``) AS premier, MAX(``offset``) AS dernier
FROM dev_rows GROUP BY topic, ``partition`` ORDER BY topic, ``partition``;

SELECT topic, COUNT(*) AS lignes,
       COUNT(DISTINCT named_struct(
           'fichier', source_file, 'revision', source_revision,
           'position', CASE WHEN topic = 'market-data' THEN source_line ELSE source_record END
       )) AS provenances_distinctes,
       SUM(CASE WHEN kafka_value IS NULL OR kafka_timestamp IS NULL
           OR source_file IS NULL OR source_line IS NULL
           OR (topic = 'financial-news' AND (source_revision IS NULL OR source_record IS NULL))
           OR NOT (CAST(kafka_key AS STRING) <=> get_json_object(CAST(kafka_value AS STRING), '$.symbol'))
           THEN 1 ELSE 0 END) AS anomalies_metadonnees,
       SUM(CASE WHEN raw_payload_extracted AND
           (raw_payload <=> get_json_object(CAST(kafka_value AS STRING), '$.raw_payload'))
           THEN 0 ELSE 1 END) AS anomalies_payload
FROM dev_rows GROUP BY topic ORDER BY topic;

WITH dates AS (
  SELECT topic, CAST(kafka_key AS STRING) AS symbole,
         TRY_CAST(SUBSTRING(CASE WHEN topic = 'market-data'
           THEN get_json_object(raw_payload, '$.date')
           ELSE get_json_object(raw_payload, '$.Date') END, 1, 10) AS DATE) AS jour
  FROM dev_rows
)
SELECT topic, symbole, YEAR(jour) AS annee, COUNT(*) AS lignes, MIN(jour) AS debut, MAX(jour) AS fin
FROM dates GROUP BY topic, symbole, YEAR(jour) ORDER BY topic, symbole, annee;
"@
docker @compose exec -T spark-master /opt/spark/bin/spark-sql @spark -e $sql
if ($LASTEXITCODE -ne 0) { throw 'Réconciliation Bronze en échec.' }
```

Résultat attendu : 2 520 prix et 965 actualités, zéro doublon d’offset, zéro anomalie de métadonnées ou de payload. Bronze conserve les messages originaux et leurs provenances en Parquet Snappy, avec des checkpoints distincts. `availableNow` traite les offsets disponibles puis s’arrête.

## 3. Silver — nettoyage et alignement

Construire le driver Silver avant cette étape. Market valide OHLCV et les séances NYSE ; News déduplique les titres et les rattache à la séance pertinente. Les heures conventionnelles de minuit External sont considérées inconnues. Exécuter Market avant News.

```powershell
$compose = @('compose','--env-file','.env.example','--profile','ingestion','--profile','silver')
# Démarrer ou conserver uniquement HDFS et Spark pour cette exécution.
docker @compose up -d --no-build --pull never --no-recreate namenode datanode spark-master spark-worker
if ($LASTEXITCODE -ne 0) { throw 'HDFS ou Spark indisponible.' }

# Vérifier le DataNode, le Safe Mode et le contexte avant de lancer Silver.
docker @compose exec -T namenode /opt/hadoop/bin/hdfs dfsadmin -report
docker @compose exec -T namenode /opt/hadoop/bin/hdfs dfsadmin -safemode get
docker @compose exec -T namenode /opt/hadoop/bin/hdfs dfs -ls /datalake/development /datalake/development/bronze

# Garder un seul exécuteur et rendre le driver joignable sur le réseau Compose.
$root = 'hdfs://namenode:9000/datalake/development'
$spark = @('--master', 'spark://spark-master:7077', '--deploy-mode', 'client',
    '--conf', 'spark.driver.host=silver', '--conf', 'spark.pyspark.python=python3',
    '--conf', 'spark.sql.shuffle.partitions=8', '--driver-memory', '768m',
    '--executor-memory', '768m', '--executor-cores', '1', '--total-executor-cores', '1')

# Publier Market et vérifier le succès avant de soumettre News.
docker @compose run --rm --no-deps --pull never --use-aliases silver @spark /app/src/processing/market_to_silver.py --root $root
if ($LASTEXITCODE -ne 0) { throw 'Échec Silver Market.' }

# Publier News avec le contexte Market qui vient d’être validé.
docker @compose run --rm --no-deps --pull never --use-aliases silver @spark /app/src/processing/news_to_silver.py --root $root
if ($LASTEXITCODE -ne 0) { throw 'Échec Silver News.' }
```

Résultat : 2 520 prix et 965 actualités conservés, 965/965 actualités rattachées à une séance, zéro rejet et zéro doublon.

## 4. Entraînement dans Zeppelin

Si le modèle existe déjà dans HDFS, passer directement à la prédiction. Sinon, préparer le corpus avec `src/ml/prepare_sentiment_training.py` (consulter les options du script), puis déposer le Parquet préparé dans HDFS. Les guides fournis ne précisent pas la commande CLI exacte de préparation : ne pas supposer ses arguments.

```powershell
docker compose --env-file .env.example --profile ml --profile ingestion up -d --no-build --pull never --no-recreate namenode datanode zeppelin
# Après génération du Parquet local, sur une installation neuve :
docker cp datasets/prepared/sentiment_training.parquet financial-namenode:/tmp/sentiment_training.parquet
docker exec financial-namenode /opt/hadoop/bin/hdfs dfs -mkdir -p /datalake/ml/sentiment_training
docker exec financial-namenode /opt/hadoop/bin/hdfs dfs -put /tmp/sentiment_training.parquet /datalake/ml/sentiment_training/sentiment_training.parquet
```

Ouvrir http://localhost:8082 et importer les notebooks [classique](../../notebooks/zeppelin/02_Sentiment_Classification.zpln) et [FinBERT](../../notebooks/zeppelin/03_FinBERT_SparkML_Transfer_Learning.zpln). Vérifier les droits HDFS de Zeppelin sur les répertoires ML et modèles avant l’entraînement. Exécuter le notebook classique en premier pour préparer les affectations Train/Validation/Test, puis le notebook FinBERT.

Configurer l’interpréteur Spark avant la session FinBERT : master `spark://spark-master:7077`, mode client, driver 1g, exécuteur 768m, un cœur ; dépendance `com.johnsnowlabs.nlp:spark-nlp_2.12:5.5.3` avec exclusions `org.scala-lang:scala-library`, `org.scala-lang:scala-reflect`, `org.scala-lang:scala-compiler`. Définir `spark.jsl.settings.pretrained.cache_folder` à `hdfs://namenode:9000/datalake/ml/pretrained_cache`.

Distribuer les JAR au Worker avant les calculs :
```scala
%spark
// Distribuer au Worker les JAR résolus par l’interpréteur Zeppelin.
val depotNlp = new java.io.File("/opt/zeppelin/local-repo/spark")
val jarsNlp = Option(depotNlp.listFiles()).getOrElse(Array.empty[java.io.File])
  .filter(f => f.isFile && f.getName.endsWith(".jar"))
require(jarsNlp.exists(_.getName == "spark-nlp_2.12-5.5.3.jar"), "JAR Spark NLP 5.5.3 introuvable")
jarsNlp.foreach(jar => sc.addJar(jar.getAbsolutePath))
println(s"JAR enregistrés depuis le dépôt Zeppelin : ${jarsNlp.length}")
```

Le corpus contient 4 838 textes (3 385 Train, 726 Validation, 727 Test). Le meilleur modèle classique obtient 78,54 % d’accuracy et 73,53 % de macro-F1 sur Test ; FinBERT + régression logistique obtient 81,71 % et 78,26 %. Les poids FinBERT sont gelés. Le pipeline retenu est sauvegardé sous `/datalake/models/finbert_sparkml_v1`.

## 5. Prédiction des sentiments

Arrêter Zeppelin après sauvegarde du modèle pour libérer la mémoire, sans supprimer son conteneur. Vérifier la présence du modèle et préparer le JAR Scala et les dépendances Spark NLP.

```powershell
docker compose --env-file .env.example --profile ml stop zeppelin
docker exec financial-namenode /opt/hadoop/bin/hdfs dfs -ls /datalake/models/finbert_sparkml_v1
$compose = @('compose','--env-file','.env.example','--profile','ingestion')
$work = '/tmp/financial-prediction-' + [guid]::NewGuid().ToString('N')
docker @compose exec -T spark-master mkdir $work
$application = "$work/predict_sentiment.jar"
docker @compose exec -T spark-master java -Xmx768m -cp '/opt/spark/jars/*' scala.tools.nsc.Main -usejavacp -encoding UTF-8 -d $application /app/src/ml/predict_sentiment.scala
if ($LASTEXITCODE -ne 0) { throw 'Compilation Scala en échec.' }
```

```powershell
# Transférer une seule fois les JAR existants vers le cache du Master Spark.
$cache = '/tmp/financial-spark-nlp-5.5.3'
docker @compose exec -T spark-master test -d $cache
if ($LASTEXITCODE -eq 1) {
    docker @compose exec -T spark-master mkdir $cache
    if ($LASTEXITCODE -ne 0) { throw 'Création du cache Spark NLP en échec.' }
    cmd.exe /d /c "docker export financial-zeppelin | docker exec -i financial-spark-master tar -xf - -C $cache --strip-components=4 --wildcards opt/zeppelin/local-repo/spark/*.jar"
    if ($LASTEXITCODE -ne 0) { throw 'Transfert interrompu. Vérifier le cache partiel avant de reprendre.' }
} elseif ($LASTEXITCODE -ne 0) {
    throw 'Vérification du cache Spark NLP en échec.'
}

# Vérifier la présence de Spark NLP 5.5.3 et l’absence de bibliothèques Scala concurrentes.
$jars = [string[]]@(docker @compose exec -T spark-master find $cache -maxdepth 1 -type f -name '*.jar')
if ($LASTEXITCODE -ne 0 -or $jars.Count -ne 84 -or $jars -notcontains "$cache/spark-nlp_2.12-5.5.3.jar" -or ($jars -match '/scala-(library|reflect|compiler)-')) {
    throw 'Cache Spark NLP incomplet ou incohérent. Aucune dépendance ne sera résolue en ligne.'
}
[Array]::Sort($jars, [StringComparer]::Ordinal)

# Comparer l’empreinte des 84 JAR à l’inventaire vérifié dans Zeppelin.
$digests = @(docker @compose exec -T spark-master sha256sum @jars)
if ($LASTEXITCODE -ne 0 -or $digests.Count -ne $jars.Count) { throw 'Calcul des empreintes des JAR en échec.' }
$manifest = (($digests | ForEach-Object { $_.Replace("  $cache/", '  ') }) -join "`n") + "`n"
$sha = [System.Security.Cryptography.SHA256]::Create()
try {
    $fingerprint = [BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($manifest))).Replace('-', '').ToLowerInvariant()
} finally {
    $sha.Dispose()
}
if ($fingerprint -ne '1a4b938a55ba8a55c144db4540aa23c6f6bd7e62a6b32027e7b7a6c3668fff2e') {
    throw "Les JAR copiés diffèrent de l’inventaire Zeppelin validé."
}
```

```powershell
# Soumettre le lot Development sur le cluster existant avec un cœur et contrôler le volume attendu.
$root = 'hdfs://namenode:9000/datalake/development'
$spark = @('--master', 'spark://spark-master:7077', '--deploy-mode', 'client', '--conf', 'spark.driver.host=spark-master', '--driver-memory', '1g', '--executor-memory', '768m', '--executor-cores', '1', '--total-executor-cores', '1', '--conf', 'spark.sql.shuffle.partitions=4', '--conf', 'spark.ui.showConsoleProgress=false')
docker @compose exec -T spark-master /opt/spark/bin/spark-submit @spark --jars ($jars -join ',') --class PredictSentiment $application $root 965
if ($LASTEXITCODE -ne 0) { throw 'Prédiction du lot Development en échec. Consulter le bilan et le staging.' }
```

Résultat : 965 prédictions (69 positives, 864 neutres, 32 négatives), enregistrées dans `silver/sentiment_predictions`. Durée observée : 343 s. Les titres FNSPID ne sont pas annotés : leur exactitude n’est pas mesurée.

## 6. Gold — agrégation et enrichissement

Agrégation par symbole, séance et version du modèle, puis jointure gauche avec les prix. Les séances sans actualité conservent des compteurs à zéro et des mesures de sentiment nulles.

```powershell
# Sélectionner le lot Développement et limiter le job Spark à un exécuteur d’un cœur.
$root = 'hdfs://namenode:9000/datalake/development'
$model = 'finbert_sparkml_v1'
$sparkArgs = @(
    '--master', 'spark://spark-master:7077', '--deploy-mode', 'client',
    '--driver-memory', '768m', '--executor-memory', '768m',
    '--executor-cores', '1', '--total-executor-cores', '1',
    '--conf', 'spark.driver.host=spark-master', '--conf', 'spark.pyspark.python=python3',
    '--conf', 'spark.sql.shuffle.partitions=4', '--conf', 'spark.ui.showConsoleProgress=false'
)

# Publier Gold depuis le conteneur Spark Master déjà actif.
docker exec -e PYTHONPATH=/app -e PYTHONDONTWRITEBYTECODE=1 financial-spark-master /opt/spark/bin/spark-submit @sparkArgs /app/src/processing/daily_sentiment.py --root $root --model-version $model
if ($LASTEXITCODE -ne 0) { throw 'Agrégation Gold en échec. Consulter la sortie Spark.' }
```

```powershell
# Sélectionner Développement et limiter Spark à un seul exécuteur d’un cœur.
$compose = @('compose', '--env-file', '.env.example', '--profile', 'ingestion', '--profile', 'silver')
$root = 'hdfs://namenode:9000/datalake/development'
$sparkArgs = @(
    '--master', 'spark://spark-master:7077', '--deploy-mode', 'client',
    '--driver-memory', '768m', '--executor-memory', '768m',
    '--executor-cores', '1', '--total-executor-cores', '1',
    '--conf', 'spark.driver.host=silver', '--conf', 'spark.pyspark.python=python3',
    '--conf', 'spark.sql.shuffle.partitions=4', '--conf', 'spark.ui.showConsoleProgress=false'
)

# Enrichir les prix, contrôler les volumes et publier financial_analytics.
docker @compose run -T --rm --no-deps --pull never --use-aliases silver @sparkArgs /app/src/processing/financial_analytics.py --root $root --model-version finbert_sparkml_v1 --expected-counts 2520 518 965
if ($LASTEXITCODE -ne 0) { throw 'Enrichissement Gold en échec. Consulter la sortie Spark.' }
```

Résultats : 518 agrégats (47,5 s), 2 520 observations enrichies (88,9 s), 965 actualités conservées. Les cinq séances de référence ont un rendement indisponible.

## 7. Elasticsearch


```powershell
# Démarrer les deux services Analytics depuis les images préparées.
docker compose --env-file .env.example --profile analytics up -d --no-build --pull never elasticsearch kibana
if ($LASTEXITCODE -ne 0) { throw 'Démarrage des services Analytics en échec.' }
```

```powershell
# Vérifier la santé du cluster avant de lancer le job.
$es = 'http://127.0.0.1:9200'
Invoke-RestMethod -Method Get -Uri "$es/_cluster/health" -ErrorAction Stop |
    Select-Object status, number_of_nodes, unassigned_shards

# Indexer Développement avec un exécuteur d’un cœur et contrôler les six compteurs.
$sparkArgs = @(
    '--master', 'spark://spark-master:7077', '--deploy-mode', 'client',
    '--driver-memory', '768m', '--executor-memory', '768m',
    '--executor-cores', '1', '--total-executor-cores', '1',
    '--conf', 'spark.driver.host=spark-master', '--conf', 'spark.pyspark.python=python3',
    '--conf', 'spark.sql.shuffle.partitions=4', '--conf', 'spark.ui.showConsoleProgress=false'
)
docker exec -e PYTHONPATH=/app -e PYTHONDONTWRITEBYTECODE=1 financial-spark-master /opt/spark/bin/spark-submit @sparkArgs /app/src/indexing/index_financial_analytics.py --context development --batch-size 200 --expected-counts 2520 5 518 2002 965 5
if ($LASTEXITCODE -ne 0) { throw "Indexation Gold en échec. Vérifier le candidat et l’alias." }
```

```powershell
# Confirmer la cible, le mapping et les settings de l’alias publié.
$es = 'http://127.0.0.1:9200'
$alias = 'financial-daily-analysis-development'
Invoke-RestMethod -Method Get -Uri "$es/_alias/$alias" -ErrorAction Stop | ConvertTo-Json -Depth 8
Invoke-RestMethod -Method Get -Uri "$es/$alias/_mapping" -ErrorAction Stop | ConvertTo-Json -Depth 10
Invoke-RestMethod -Method Get -Uri "$es/$alias/_settings?filter_path=*.settings.index.number_of_shards,*.settings.index.number_of_replicas,*.settings.index.blocks.write" -ErrorAction Stop | ConvertTo-Json -Depth 8

# Vérifier les agrégations de Développement sur l’alias exact.
$query = @'
{
  "size": 0,
  "track_total_hits": true,
  "aggs": {
    "symbols": {"terms": {"field": "symbol", "size": 5, "order": {"_key": "asc"}}},
    "with_news": {"filter": {"term": {"has_news": true}}},
    "without_news": {"filter": {"term": {"has_news": false}}},
    "news_count": {"sum": {"field": "news_count"}},
    "missing_return": {"missing": {"field": "daily_return_pct"}}
  }
}
'@
$result = Invoke-RestMethod -Method Post -Uri "$es/$alias/_search?allow_partial_search_results=false" -ContentType 'application/json' -Body $query -ErrorAction Stop
$result.hits.total | Format-List
$result.aggregations | ConvertTo-Json -Depth 8

# Vérifier l’identifiant et les NULL de la séance de référence sur un document réel.
Invoke-RestMethod -Method Get -Uri "$es/$alias/_doc/A_2017-12-29" -ErrorAction Stop | ConvertTo-Json -Depth 8
```

L’alias `financial-daily-analysis-development` doit exposer 2 520 documents et 28 champs, avec 518 observations avec actualités et 2 002 sans actualité. L’indexation publie un instantané vérifié avant le basculement atomique de l’alias.

## 8. Kibana

Ouvrir http://localhost:5601. Sur une instance vierge, importer le bundle sauvegardé (inclut la Data View). Si les objets existent déjà, ne pas les écraser : utiliser le script de création/export après vérification de la Data View `Financial Analytics - Development`, alias exact `financial-daily-analysis-development`, champ temporel `date`.

```powershell
# Restaurer le bundle dans un espace sans collision, avec protection des objets en place.
$bundle = 'dashboards/kibana/financial-analytics-development.ndjson'
$reply = curl.exe --silent --show-error --fail-with-body -X POST 'http://localhost:5601/api/saved_objects/_import?overwrite=false' -H 'kbn-xsrf: financial-analytics' -F "file=@$bundle"
if ($LASTEXITCODE -ne 0) { throw "Appel HTTP d’import Kibana en échec." }
$imported = ($reply -join "`n") | ConvertFrom-Json
if (-not $imported.success) { $imported.errors | ConvertTo-Json -Depth 8; throw 'Import Kibana incomplet.' }
$imported | Select-Object success, successCount
```

Autre méthode, si la Data View existe :

```powershell
python -B .\scripts\create_kibana_dashboard.py --context development
if ($LASTEXITCODE -ne 0) { throw 'Création Kibana en échec.' }
```

- [Dashboard principal](http://localhost:5601/app/dashboards#/view/3f79cdfa-431d-512a-98c7-154dc028dddc)
- [Détail par entreprise](http://localhost:5601/app/dashboards#/view/ada410b3-a028-51ab-99c9-cefa9c8d9e50)

Sélectionner la période du 29/12/2017 au 31/12/2019. Vérifier les KPI : 2 520 observations, 5 entreprises, 965 actualités, 20,56 % de couverture. Le filtre AAL doit afficher 504 observations et 176 actualités.

## 9. Consultation et arrêt

Sur un environnement déjà publié, démarrer uniquement les services nécessaires à la consultation. Les interfaces locales sont HDFS (9870), Spark Master (8080), Zeppelin (8082), Elasticsearch (9200) et Kibana (5601).

Pour arrêter les services sans effacer les données :

```powershell
docker compose --env-file .env.example --profile "*" stop
```

Ne pas utiliser `down -v` : les volumes contiennent notamment les données HDFS et les objets Kibana. En cas d’échec, contrôler les logs, les destinations et les checkpoints avant toute reprise. Les sorties Silver et Gold ne doivent pas être écrasées.
