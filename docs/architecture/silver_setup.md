# Silver Market et News

Silver traite un instantané Bronze dans Spark 3.5.1. Exécuter Market puis News dans le même contexte. Le driver Silver utilise Python 3.8 et le calendrier NYSE. Il soumet les tâches en mode client au cluster Standalone existant. Les dépendances du calendrier sont épinglées dans l’image du driver. Le Worker utilise le Python livré avec Spark pour les tâches Python. [Dépendances Silver](../../docker/silver/requirements-silver.txt) · [Références](../references/silver.md)

## Contextes d’exécution

Passer l’URI HDFS complète à `--root`, avec le préfixe `hdfs://namenode:9000` et le chemin du contexte. Market et News utilisent la même racine pour lire Bronze et publier Silver. Les rejets, bilans, fichiers de staging et verrous sont propres à ce contexte.

| Piste | Racine HDFS | Statut Silver |
| --- | --- | --- |
| Pilote | `/datalake/pilots/<id>` | Validé pour `20261211-205645` |
| Développement | `/datalake/development` | Validé sur les cinq symboles du lot 2018–2019 |
| Final | `/datalake/final` | À valider |
| Démonstration | `/datalake/demo` | À valider |

## Chemins et règles

Les chemins ci-dessous sont relatifs à la racine sélectionnée.

| Usage | Market | News |
| --- | --- | --- |
| Entrée Parquet | `bronze/market_data` | `bronze/financial_news` |
| Sortie Parquet Snappy | `silver/market_data` | `silver/financial_news` |
| Rejets Parquet | `silver/rejected/market_data` | `silver/rejected/financial_news` |
| Bilan JSON | `silver/_quality/market_data` | `silver/_quality/financial_news` |
| Date utilisée pour les partitions `year/month` | Séance | Publication locale |

Market contrôle les dates et les valeurs OHLCV. Il isole les prix hors séance NYSE avec `outside_nyse_session`, signale les volumes nuls et conserve une clôture ajustée indisponible à `null`. Le nombre de séances manquantes est mesuré entre les bornes observées par symbole. Les tests à grande échelle restent à faire pour le calendrier historique par symbole.

News exige le marqueur `_SUCCESS` de Silver Market. Pour une date seule ou le minuit conventionnel d’External, il conserve `published_at = null` et utilise la première séance ouverte à partir de la date d’origine. Pour une heure avec fuseau explicite, il conserve l’instant UTC et calcule la date locale à New York. Il retient la séance locale jusqu’à l’heure de clôture incluse, y compris lors d’une fermeture anticipée, puis la séance suivante. Les week-ends et jours fériés sont reportés à la prochaine séance. Une heure invalide ou dépourvue de fuseau hors convention rejoint les rejets. Une actualité valide sans prix correspondant reste dans Silver. [Contrat des actualités](data_contracts.md#27-alignement-avec-les-séances-boursières)

Le timestamp d’ingestion métier vient du producteur et la provenance Kafka reste disponible en Bronze et dans les rejets. Les doublons sont départagés par l’horodatage producteur, puis l’horodatage Kafka, la partition et l’offset décroissants. Une différence entre valeurs normalisées d’une même clé est signalée dans les rejets et dans le bilan. Le titre garde sa casse et sa ponctuation pour la future inférence. [Interface de prédiction](#interfaces-avec-la-prédiction-et-gold)

## Construire et tester après autorisation

L’image de base locale est `apache/spark:3.5.1`. La construction installe les roues Python du calendrier. Les tests `local[2]` utilisent des Parquet temporaires et simulent les opérations de publication HDFS.

```powershell
# Sélectionner les profils HDFS, Spark et Silver, puis vérifier Compose et l’image de base.
$compose = @('compose', '--env-file', '.env.example', '--profile', 'ingestion', '--profile', 'silver')
docker @compose config --no-env-resolution --quiet
if ($LASTEXITCODE -ne 0) { throw 'Configuration Compose invalide.' }
docker image inspect apache/spark:3.5.1 --format '{{.Id}}'
if ($LASTEXITCODE -ne 0) { throw 'Image Spark locale introuvable.' }

# Construire uniquement le driver Silver et exécuter les tests ciblés.
docker @compose build silver
if ($LASTEXITCODE -ne 0) { throw 'Construction du driver Silver en échec.' }
docker @compose run --rm --no-deps --pull never --entrypoint python3 silver -m unittest discover -s /app/tests/unit -p 'test_*_to_silver.py'
if ($LASTEXITCODE -ne 0) { throw 'Tests Silver en échec.' }
```

## Exécuter Market puis News

Vérifier l’accès aux entrées Bronze et les droits d’écriture de l’utilisateur Spark sous la racine choisie. Utiliser un Bronze stabilisé pendant le calcul. Le bloc ci-dessous reproduit l’enchaînement validé sur Développement. Pour un nouveau pilote, renseigner sa racine dans `$root` après la préparation de Bronze. Le job refuse les destinations déjà présentes par défaut.

```powershell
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

## Écritures et reprise

Le verrou `silver/_locks/silver.lock` réserve le contexte aux jobs Silver et contient l’identifiant du run. Chaque job relit ses trois sorties sous `silver/_staging/<table>/<run>` et contrôle schéma, clés, partitions et compteurs avant publication. Un lot vide produit un Parquet typé sans répertoire de partition. La publication échoue si une destination apparaît entre le contrôle et le renommage.

`--overwrite` remplace l’intégralité des trois sorties du flux après sauvegarde sous `silver/_backup/<table>/<run>`. Réserver cette option à un remplacement approuvé. Une erreur rattrapée pendant la publication déclenche la restauration des anciennes sorties et place les nouvelles sorties déjà publiées sous `silver/_failed/<table>/<run>`. Un arrêt brutal ou une restauration incomplète peut laisser le verrou et des chemins intermédiaires. Avant toute reprise, confirmer l’arrêt du job, relever le run enregistré dans le verrou et examiner en lecture seule les sorties finales, le staging, la sauvegarde et la zone d’échec. La remise en état et la libération manuelle du verrou demandent alors une décision explicite.

## Résultats validés

L’image Docker Silver a été construite et les **35 tests sur 35** ont réussi. L’exécution distribuée des deux jobs sur Spark Standalone et HDFS a été confirmée sur Pilote et Développement.

| Contrôle | Pilote | Développement |
| --- | ---: | ---: |
| Prix reçus et conservés | 1 / 1 | 2 520 / 2 520 |
| Actualités reçues et conservées | 1 / 1 | 965 / 965 |
| Rejets Market et News | 0 | 0 |
| Doublons Market et News | 0 | 0 |
| Actualités associées à un prix | 1 / 1 (100 %) | 965 / 965 (100 %) |

Sur Développement, Market couvre le 29 décembre 2017 au 31 décembre 2019, sur **25 partitions mensuelles**. Les cinq symboles `A`, `AAL`, `AAOI`, `AAP` et `ABBV` ont chacun 504 séances, sans séance manquante dans leurs bornes observées. La séance du 29 décembre 2017 est conservée comme référence pour le premier rendement de 2018. News couvre le 4 janvier 2018 au 27 décembre 2019, sur 24 partitions mensuelles. Trois publications hors séance ont été rattachées à la prochaine séance ouverte.

### Comparaison avec les Parquet transmis

Dans Spark SQL, lire les sorties de `/datalake/development/silver/` et les Parquet transmis par Imane. Garder le partitionnement `year/month` à la lecture des deux côtés. Comparer les noms et les types des colonnes, puis projeter les colonnes dans le même ordre avec une session UTC. Exécuter `EXCEPT ALL` dans chaque sens pour comparer les valeurs en tenant compte du nombre d’occurrences de chaque ligne. Les noms physiques des fichiers restent des détails d’écriture. [Opérateurs ensemblistes de Spark SQL 3.5.1](https://archive.apache.org/dist/spark/docs/3.5.1/sql-ref-syntax-qry-select-setops.html)

```sql
-- Comparer deux vues dont les colonnes ont été alignées, pour Market puis pour News.
SELECT 'HDFS vers Imane' AS sens, COUNT(*) AS ecarts
FROM (SELECT * FROM silver_hdfs EXCEPT ALL SELECT * FROM silver_imane) AS difference
UNION ALL
SELECT 'Imane vers HDFS' AS sens, COUNT(*) AS ecarts
FROM (SELECT * FROM silver_imane EXCEPT ALL SELECT * FROM silver_hdfs) AS difference;
```

| Table | Schéma identique | HDFS vers Imane | Imane vers HDFS |
| --- | ---: | ---: | ---: |
| Market | 12 colonnes | 0 | 0 |
| News | 13 colonnes | 0 | 0 |

Les bilans Silver vérifient que le nombre de lignes reçues est égal à la somme des lignes conservées, des lignes invalides et des doublons. Les exports transmis sont conservés hors du dépôt.

### Limites des données sources

Les 965 actualités de développement ont `published_at = NULL`. FNSPID External fournit un minuit conventionnel pour ce lot. L’alignement utilise donc la date civile et la première séance ouverte à partir de celle-ci. Le lot permet de vérifier ce rattachement et la couverture des prix. Les horaires exacts de publication et la répartition intrajournalière des actualités restent indéterminés.

Les 965 titres sont renseignés. `article` et `summary` sont tous deux nuls sur ce lot. L’inférence pourra exploiter le titre. La couverture observée de 100 % décrit l’existence d’un prix pour le couple symbole–séance de chaque actualité dans le lot.

## Interfaces avec la prédiction et Gold

1. Dans le contexte choisi, lire `silver/financial_news`, fournir `title` à l’entrée `text` de FinBERT et compléter `silver/sentiment_predictions`. Dériver `news_id` de la même clé structurée que la déduplication Silver et utiliser `(news_id, model_version)` avec `model_version = finbert_sparkml_v1`. Conserver `published_at` nul lorsqu’il est indéterminé. Le modèle est commun aux contextes sous `/datalake/models/finbert_sparkml_v1/`. [Contrat de prédiction](data_contracts.md#4-contrat-des-prédictions-du-sentiment-sentiment-prediction)
2. Pour `gold/daily_sentiment`, filtrer une version du modèle, écarter de l’agrégation les prédictions sans `trading_date` et agréger par symbole et séance. Les titres restent disponibles dans Silver. Le score agrégé du contrat est `avg_sentiment_score`. [Contrat d’agrégation](data_contracts.md#5-contrat-dagrégation-journalière-du-sentiment-daily-sentiment)
3. Pour `gold/financial_analytics`, joindre depuis `silver/market_data` sur le symbole et `date = trading_date`. Conserver les séances sans actualité avec des compteurs à zéro, des scores et proportions nuls et la version de modèle sélectionnée. Calculer les rendements après vérification de la continuité des séances et exploiter la séance de référence du 29 décembre 2017 pour le premier rendement de 2018. [Contrat d’enrichissement](data_contracts.md#6-contrat-danalyse-financière-enrichie-financial-analytics)
