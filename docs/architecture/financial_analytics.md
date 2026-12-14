# Gold — Analyse financière enrichie

Le traitement PySpark lit `silver/market_data` et `gold/daily_sentiment` dans le même contexte. Il sélectionne explicitement la version de sentiment et publie `gold/financial_analytics`, avec une ligne par `(symbol, date)`. Les 26 champs métier sont complétés par les partitions physiques `year` et `month` de la date de séance. [Contrat Gold § 6](data_contracts.md#6-contrat-danalyse-financière-enrichie-financial-analytics)

## Rendements et couverture

`LAG(close)` utilise une fenêtre partitionnée par `symbol` et ordonnée par `date`. Le calendrier NYSE provenant de l’image Silver permet de vérifier que la date observée par `LAG` est la séance précédente. La première séance de chaque symbole et la première séance après un trou gardent `previous_close`, `daily_return_pct` et `market_direction` à `NULL`. Lors d’un changement de fournisseur entre deux séances consécutives, la clôture précédente est conservée et le rendement journalier reste indisponible. Le calcul utilise `close` et conserve `adjusted_close` dans la sortie. Un rendement de `10.0` représente une variation de 10 %. [Fonctions de fenêtre Spark](https://archive.apache.org/dist/spark/docs/3.5.1/sql-ref-syntax-qry-select-window.html)

Sur Développement, les cinq observations du **29/12/2017** restent dans Gold. Elles portent la clôture de référence pour les cinq séances du **02/01/2018**, la prochaine séance NYSE. Les rendements intrajournaliers et l’amplitude restent calculables sur les observations du 29 décembre.

La jointure gauche conserve chaque prix. En l’absence d’actualité, les quatre compteurs valent zéro, les cinq mesures de sentiment valent `NULL` et `has_news` vaut `false`. Un sentiment neutre observé conserve son score numérique et `has_news = true`. Avant l’écriture, les clés des deux sources sont contrôlées et la présence d’un agrégat sans prix bloque le lot avec son effectif d’actualités. Après relecture, le traitement vérifie le schéma, les formules, la préservation des champs de prix et la réconciliation exacte des agrégats associés. [Jointures Spark SQL](https://archive.apache.org/dist/spark/docs/3.5.1/sql-ref-syntax-qry-select-join.html)

Le Parquet Snappy est écrit sous `gold/_staging/financial_analytics/<run_id>`. La promotion par renommage HDFS réutilise la fonction Silver et préserve une destination existante. Après une interruption, relever le chemin de staging et contrôler la destination avant de tenter une nouvelle exécution.

## Tests synthétiques

Le profil `silver` réutilise l’image locale Spark 3.5.1 qui contient le calendrier NYSE. Les sept tests ont réussi en `local[1]` dans un conteneur temporaire. Ils couvrent la séance de référence, les trous de calendrier, les changements de fournisseur, les séances sans actualité, les agrégats orphelins et la publication locale sans écrasement.

```powershell
# Exécuter uniquement les tests Gold de la jointure et des rendements.
$compose = @('compose', '--env-file', '.env.example', '--profile', 'silver')
docker @compose run -T --rm --no-deps --pull never -e 'PYSPARK_SUBMIT_ARGS=--driver-memory 768m pyspark-shell' --entrypoint python3 silver -m unittest discover -s /app/tests/unit -p 'test_financial_analytics.py' -v
if ($LASTEXITCODE -ne 0) { throw 'Tests Gold financial_analytics en échec.' }
```

## Développement après validation

Le binôme a validé **2 520 lignes Gold** pour cinq symboles, dont **518 avec actualités** et **2 002 sans actualité**, et **965 actualités** de `finbert_sparkml_v1` conservées. La publication Snappy et la relecture Spark SQL ont réussi après un traitement de **88,9 secondes**. Les cinq rendements indisponibles correspondent aux premières séances. Le bloc reste disponible pour reproduire le traitement dans un contexte dont la destination est libre. [Indexation Elasticsearch de Gold](elasticsearch_indexing.md)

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

Après publication, la requête suivante vérifie sur dix lignes le passage de la séance de référence au premier rendement. Pour le rapport, le bilan Gold figure dans `docs/captures/Pipeline Gold Screens/05_financial_analytics_execution.png` et le contrôle des indicateurs dans `docs/captures/Pipeline Gold Screens/06_financial_indicators.png`. Pour la vidéo, montrer une séance avec score neutre observé et une séance sans actualité.

```powershell
# Contrôler la clôture de référence et le premier rendement, dans le Parquet publié.
$sql = @'
SELECT symbol, date, close, previous_close, daily_return_pct, market_direction
FROM parquet.`hdfs://namenode:9000/datalake/development/gold/financial_analytics`
WHERE date IN (DATE '2017-12-29', DATE '2018-01-02')
ORDER BY symbol, date
'@
docker exec financial-spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.sql.catalogImplementation=in-memory --conf spark.sql.warehouse.dir=file:/tmp/financial-analytics-gold-sql --driver-memory 768m --executor-memory 768m --executor-cores 1 --total-executor-cores 1 -e $sql
if ($LASTEXITCODE -ne 0) { throw 'Relecture des séances de référence en échec.' }
```
