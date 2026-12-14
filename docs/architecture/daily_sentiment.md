# Gold – Sentiment journalier

Le traitement PySpark lit `<racine>/silver/sentiment_predictions` et réserve `gold/daily_sentiment` à une seule version du modèle. Les quatre racines du projet sont acceptées. Le job projette les champs utiles du Parquet et exécute les agrégations Spark SQL. [Contrat Gold § 5](data_contracts.md#5-contrat-dagrégation-journalière-du-sentiment-daily-sentiment)

La clé Silver `(news_id, model_version)` sert à retirer les copies identiques sur les champs lus. Des valeurs contradictoires pour une même clé bloquent la publication. Les actualités uniques sans `trading_date` restent en Silver et sont comptées à part. Les actualités des autres versions sont également comptées à part. Le traitement reprend l’alignement de séance calculé en Silver. Il contrôle notamment qu’une séance renseignée ne précède pas la date locale de publication.

Le job regroupe les lignes par `(symbol, trading_date, model_version)`. Pour chaque groupe, il calcule les compteurs des trois classes, leurs proportions dans le total, la moyenne du score signé et la moyenne des probabilités prédites non calibrées. Il réconcilie le total et les trois compteurs Gold avec les prédictions retenues et vérifie l’unicité des clés, les champs obligatoires, les bornes numériques et la somme des ratios. `aggregation_timestamp` est fixé en UTC au début du lot. Les seules séances présentes sont celles qui ont au moins une actualité retenue.

## Publication et reprise

Le job écrit dans `gold/_staging/daily_sentiment/<run_id>` en Parquet Snappy, puis relit le résultat et vérifie le contrat avant de déplacer le dossier vers `gold/daily_sentiment`. Les partitions physiques `year` et `month` dérivent de `trading_date`. Un lot sélectionné dont toutes les actualités sont sans séance produit un Parquet vide typé. Le renommage sans écrasement réutilise la fonction Silver. Si une destination existe déjà ou apparaît pendant le calcul, elle est préservée. Après une interruption, vérifier la destination et le chemin de staging indiqué dans la sortie avant toute reprise. Cette version publie un instantané complet. Le remplacement d’un lot publié et la mise à jour par partition restent à valider. [Références Spark et HDFS](../references/silver.md#agrégation-gold)

## Tests synthétiques dans Docker

Les sept tests ont réussi dans le Spark Master existant avec PySpark fourni par l’image. Ils couvrent le regroupement, les doublons, les entrées invalides, les écarts de qualité, le lot sans séance, le partitionnement Snappy et la protection d’une sortie existante. Ils utilisent uniquement des fichiers temporaires sur le système de fichiers local du conteneur.

```powershell
# Copier les petites fixtures de test dans un répertoire propre à cette exécution.
$work = '/tmp/financial-gold-tests-' + [guid]::NewGuid().ToString('N')
docker exec financial-spark-master mkdir $work
if ($LASTEXITCODE -ne 0) { throw 'Répertoire de tests Gold indisponible.' }
docker cp .\tests\unit\test_daily_sentiment.py "financial-spark-master:$work/test_daily_sentiment.py"
if ($LASTEXITCODE -ne 0) { throw 'Copie des tests Gold en échec.' }

# Exécuter la suite locale, avec le système de fichiers local et un seul cœur.
$testArgs = @('--master', 'local[1]', '--driver-memory', '768m', '--conf', 'spark.ui.enabled=false', '--conf', 'spark.hadoop.fs.defaultFS=file:///')
docker exec -e PYTHONPATH=/app -e PYTHONDONTWRITEBYTECODE=1 financial-spark-master /opt/spark/bin/spark-submit @testArgs "$work/test_daily_sentiment.py"
if ($LASTEXITCODE -ne 0) { throw 'Tests Gold en échec.' }
```

## Développement après validation

Le binôme a confirmé **518 agrégats publiés et vérifiés dans HDFS**, **965 actualités conservées** et zéro anomalie en **47,5 secondes** en Développement. Les 965 prédictions `finbert_sparkml_v1` avaient toutes une séance, dont 864 neutres, 69 positives et 32 négatives. La colonne `avg_sentiment_score` est utilisée par l’enrichissement financier. Le bloc ci-dessous sert à reproduire le traitement dans un contexte où la destination est disponible. [Enrichissement financier Gold](financial_analytics.md)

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

La capture locale `docs/captures/Pipeline Gold Screens/02_daily_sentiment_execution.png` présente le bilan du lot validé. `docs/captures/Pipeline Gold Screens/04_daily_sentiment_hdfs.png` montre la publication HDFS. Pour la démonstration, montrer comment plusieurs prédictions d’un même symbole deviennent une ligne par séance.
