# Financial Analytics

## Project Overview

Financial Analytics is a Big Data project designed to integrate financial market data and financial news into a unified data lake architecture.

The project aims to analyze financial news sentiment and explore its relationship with stock market movements through distributed data processing, machine learning, and interactive dashboards.

## Objectives

- Replay historical FNSPID prices and stream historical External news into Kafka.
- Implement distributed data ingestion using Apache Kafka.
- Build a Medallion Architecture (Bronze, Silver, and Gold).
- Process and store financial data using Apache Spark, HDFS, and Parquet.
- Train and compare financial sentiment classification models using Spark ML.
- Investigate consensus-based sample weighting for sentiment classification.
- Enrich stock market data with aggregated sentiment indicators.
- Create interactive financial dashboards using Elasticsearch and Kibana.

## Architecture

Le pipeline historique suit l’architecture Medallion sur HDFS, au format Parquet :

- **Ingestion et Bronze** : les CSV de prix locaux et `All_external.csv` lu progressivement depuis Hugging Face alimentent `market-data` et `financial-news`. Spark Structured Streaming sert à conserver les messages Kafka et les données originales en Bronze.
- **Silver** : Spark SQL assure la sélection des champs métier, la standardisation, le traitement des valeurs manquantes, la déduplication et les contrôles de qualité.
- **Entraînement et prédiction** : Financial PhraseBank alimente un flux batch indépendant en Scala Spark ML dans Zeppelin. Le `PipelineModel` sauvegardé sert ensuite à classifier les titres de Silver.
- **Gold et restitution** : agréger le sentiment par symbole et séance, puis enrichir les observations boursières par jointure gauche. Elasticsearch publie les résultats via un alias par contexte. Kibana présente les indicateurs et les contrôles de filtrage.

L’exécution du pipeline repose sur Docker Compose. Les contrats de données décrivent les schémas et les chemins de chaque couche. Le journal de réalisation distingue les résultats vérifiés des étapes à venir. [Contrats de données](docs/architecture/data_contracts.md) · [Journal de réalisation](docs/report/journal_realisation.md)

## Technologies

| Technology | Purpose |
|---|---|
| Docker & Docker Compose | Containerized infrastructure |
| Apache Kafka | Data ingestion |
| Apache Spark | Distributed data processing |
| HDFS | Distributed data storage |
| Apache Parquet | Columnar storage format |
| Spark ML | Sentiment classification |
| Apache Zeppelin | Machine learning experimentation |
| Elasticsearch | Data indexing and search |
| Kibana | Interactive dashboards |
| Python & JupyterLab | Exploratory data analysis |

## Sources du pipeline cible

| Source | Usage |
|---|---|
| FNSPID — CSV locaux dans `datasets/stock_price/full_history/` | Rejeu des prix boursiers journaliers historiques. |
| FNSPID — `All_external.csv` sur Hugging Face | Lecture distante progressive des actualités historiques, sans copie intégrale locale. |
| Financial PhraseBank | Entraînement et comparaison des modèles de sentiment. |

Les tests Finnhub et Twelve Data, les échantillons External et Nasdaq et leur benchmark distant sont conservés comme études préliminaires. Voir le [journal de réalisation](docs/report/journal_realisation.md) et les [références](docs/references/).

## Getting Started

### Prerequisites

- Docker Desktop
- Docker Compose
- Git

### Configuration de l’environnement

Pour lancer JupyterLab, créer `.env` à partir de `.env.example`. Seuls les notebooks préliminaires de faisabilité API nécessitent de renseigner les clés. Le pipeline historique cible utilise les CSV FNSPID et la source publique External.

### Start JupyterLab

```bash
# Start the exploratory data analysis environment.
docker compose --profile data up -d jupyter
```

Access JupyterLab at:

http://localhost:8888/lab

### Stop JupyterLab

```bash
# Stop the JupyterLab container.
docker compose --profile data stop jupyter
```

## Producers historiques Kafka

[Market](src/producers/market_producer.py) lit les CSV locaux et accepte les deux ordres d’en-tête. Sans `--symbols`, il parcourt tous les fichiers. [News](src/producers/news_producer.py) lit progressivement `All_external.csv` depuis Hugging Face. `--revision` exige le SHA complet du commit FNSPID. La révision, le fichier et le rang avant filtrage permettent de retrouver le même enregistrement après un rejeu.

Les deux scripts acceptent `--symbols`, `--start-date`, `--end-date`, `--limit` et `--dry-run`. Sous filtre temporel, les dates illisibles restent sélectionnées et comptabilisées. La [publication commune](src/producers/kafka_producer.py) conserve les cellules dans `raw_payload`, borne la file Kafka et distingue les mises en file des confirmations. Une erreur arrête le rejeu avec un code non nul. Une relance repart du début de la sélection et peut produire des doublons, identifiables grâce à la provenance.

**Vérifié dans Docker le 11 décembre 2026** : image construite, 19 tests unitaires réussis et deux enregistrements sélectionnés par dry-run. News a lu la révision FNSPID épinglée depuis Hugging Face. La première livraison réelle au broker est validée dans le pilote Bronze.

### Validation dans Docker après autorisation

Construire l’image `financial-analytics-producers:1.0` une fois, après autorisation. Les commandes suivantes utilisent cette image locale et laissent les dépendances Compose à l’arrêt. La révision News est celle du [commit FNSPID qui ajoute All_external.csv](https://huggingface.co/datasets/Zihan1004/FNSPID/commit/61ab7ca49a0511401068ed1b2b25185aca744812).

```powershell
# Construire uniquement l’image du service producers.
docker compose --env-file .env.example --profile ingestion --profile producers build producers

# Exécuter les tests dans l’image sans broker.
docker compose --env-file .env.example --profile ingestion --profile producers run --no-deps --pull never -v "$(Get-Location)/tests/unit:/app/tests/unit:ro" producers python -B -m unittest discover -s tests/unit -v

# Lire et sérialiser deux prix sans publier sur Kafka.
docker compose --env-file .env.example --profile ingestion --profile producers run --no-deps --pull never producers python -m src.producers.market_producer --symbols AAPL --start-date 2023-12-27 --end-date 2023-12-28 --limit 2 --dry-run

# Lire et sérialiser deux articles de la révision choisie sans publier sur Kafka.
$revision = '61ab7ca49a0511401068ed1b2b25185aca744812'
docker compose --env-file .env.example --profile ingestion --profile producers run --no-deps --pull never producers python -m src.producers.news_producer --revision $revision --limit 2 --dry-run
```

Pour un pilote Kafka autorisé, préparer le broker et les topics, puis retirer `--dry-run` en gardant `--limit`. Vérifier le code de sortie et le nombre de messages confirmés. Les [notes Market](docs/architecture/fnspid_market_replay.md) et [News](docs/architecture/fnspid_news_replay.md) gardent les essais des prototypes.

## Bronze — pilote Kafka vers HDFS

Le [script unique](src/streaming/kafka_to_bronze.py) lance deux requêtes Structured Streaming. L’option `--root` choisit la racine HDFS du contexte. Les prix et les actualités vont respectivement dans `bronze/market_data` et `bronze/financial_news` sous cette racine. Chaque requête écrit en append au format Parquet Snappy, partitionné par jour d’ingestion Bronze UTC, avec son propre checkpoint sous `checkpoints/bronze/`.

La racine choisie par défaut est `hdfs://namenode:9000/datalake/final`. Indiquer la racine du pilote (`/datalake/pilots/<identifiant>`), du développement (`/datalake/development`) ou de la démonstration (`/datalake/demo`) dans `--root`, sous forme d’URI HDFS. Réutiliser la même racine pour reprendre un contexte.

`kafka_value` et `kafka_key` conservent les octets originaux. `topic`, `partition`, `offset` et `kafka_timestamp` portent les métadonnées Kafka. Le script expose `raw_payload` et la provenance. `raw_payload_extracted=false` rend visible un contenu absent ou non extractible. Le message original reste conservé dans tous les cas. `failOnDataLoss=true` signale un trou dans les offsets nécessaires. Conserver le checkpoint pour reprendre la même sortie. Un nouveau checkpoint sans offset explicite commence au plus ancien offset encore retenu par Kafka. Un nouveau message produit lors d’un rejeu reste conservé à son propre offset.

Le connecteur `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1` correspond à Spark 3.5.1 et Scala 2.12 et prend en charge Kafka 3.7.2. `--packages` peut résoudre les JAR au premier lancement. La commande ci-dessous réserve un cœur et 768 Mio à l’exécuteur. `--max-offsets-per-trigger` borne les micro-lots, tandis que `--available-now` s’arrête après les offsets disponibles au démarrage. En continu, omettre `--available-now` : le script traite des micro-lots toutes les 30 secondes.

### Pilote borné après autorisation

Le pilote cible le symbole `A` le 5 juin 2020. Le CSV local contient cette séance et le notebook de lecture distante enregistre une actualité External portant ce symbole à cette date. Lancer les deux producteurs sans publication concurrente afin d’attribuer les nouveaux offsets au pilote. Un préfixe HDFS distinct isole ses sorties et ses checkpoints.

```powershell
# Démarrer Kafka, HDFS et Spark avec les images locales, puis attendre les topics.
$compose = @('compose', '--env-file', '.env.example', '--profile', 'ingestion', '--profile', 'producers')
docker @compose up -d --no-build --pull never --no-recreate kafka-init namenode datanode spark-master spark-worker
if ($LASTEXITCODE -ne 0) { throw 'Démarrage incomplet.' }
docker @compose wait kafka-init
if ($LASTEXITCODE -ne 0) { throw 'Initialisation Kafka en échec.' }

# Relever le prochain offset de chaque partition avant publication.
function Get-PilotOffsets {
    foreach ($topic in @('market-data', 'financial-news')) {
        $offsets = docker @compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic $topic --time -1
        if ($LASTEXITCODE -ne 0 -or -not $offsets) { throw "Offsets indisponibles pour $topic." }
        $offsets
    }
}
$before = @(Get-PilotOffsets)

# Publier un prix et une actualité sur le même symbole et la même date.
$revision = '61ab7ca49a0511401068ed1b2b25185aca744812'
docker @compose run --no-deps --pull never producers python -m src.producers.market_producer --symbols A --start-date 2020-06-05 --end-date 2020-06-05 --limit 1
if ($LASTEXITCODE -ne 0) { throw 'Publication Market en échec.' }
docker @compose run --no-deps --pull never producers python -m src.producers.news_producer --revision $revision --symbols A --start-date 2020-06-05 --end-date 2020-06-05 --limit 1
if ($LASTEXITCODE -ne 0) { throw 'Publication News en échec.' }
$after = @(Get-PilotOffsets)
Compare-Object $before $after | Format-Table InputObject,SideIndicator
```

Vérifier `confirmés=1` dans chaque bilan. `Compare-Object` doit afficher un offset avant `<=` et un offset après `=>` pour une seule partition de chaque topic, avec un écart de 1.

```powershell
# Écrire le pilote à partir des offsets précédant les deux publications.
$pilotRoot = 'hdfs://namenode:9000/datalake/pilots/' + (Get-Date -Format 'yyyyMMdd-HHmmss')
$connector = 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1'
docker @compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.jars.ivy=/tmp/financial-ivy --packages $connector --driver-memory 768m --executor-memory 768m --executor-cores 1 --total-executor-cores 1 /app/src/streaming/kafka_to_bronze.py --root $pilotRoot --available-now --start-offsets @before
if ($LASTEXITCODE -ne 0) { throw 'Écriture Bronze en échec.' }

# Relire les deux sorties et comparer leurs offsets à ceux du broker.
$sql = @"
CREATE TEMPORARY VIEW pilot_market USING parquet OPTIONS (path '$pilotRoot/bronze/market_data');
CREATE TEMPORARY VIEW pilot_news USING parquet OPTIONS (path '$pilotRoot/bronze/financial_news');
SELECT topic, ``partition``, COUNT(*) AS lignes, MIN(``offset``) AS premier_offset,
       MAX(``offset``) AS dernier_offset,
       SUM(CASE WHEN raw_payload_extracted THEN 0 ELSE 1 END) AS payloads_non_extraits
FROM (SELECT * FROM pilot_market UNION ALL SELECT * FROM pilot_news) pilot
GROUP BY topic, ``partition`` ORDER BY topic, ``partition``;
"@
docker @compose exec -T spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 --conf spark.driver.host=spark-master --driver-memory 768m --executor-memory 768m --executor-cores 1 --total-executor-cores 1 -e $sql
if ($LASTEXITCODE -ne 0) { throw 'Relecture Bronze en échec.' }
```

Résultat attendu : **une ligne et zéro payload non extrait par topic**, avec `premier_offset = dernier_offset = offset initial` sur la partition modifiée. Un second lancement du même `spark-submit` avec le même `$pilotRoot` et sans nouvelle publication doit laisser les comptes identiques. Pour le flux permanent, omettre `--root`, `--start-offsets` et `--available-now` afin d’utiliser les chemins par défaut et la consommation continue.

**Pilote validé le 11 décembre 2026 : un prix et une actualité pour `A` le 5 juin 2020, confirmés en partition 2 à l’offset 0 sur chacun des topics. Dans `/datalake/pilots/20261211-205645`, `availableNow` a donné une ligne Parquet par topic, zéro payload non extrait, et des valeurs brutes et métadonnées préservées. La relance avec les mêmes checkpoints a produit une relecture SQL identique, sans duplication supplémentaire.**

### Développement — lot cohérent 2018–2019

**Bronze développement validé le 11 décembre 2026.** La relecture de `/datalake/development` a confirmé 965 actualités External et 2 520 prix pour `A`, `AAL`, `AAOI`, `AAP` et `ABBV`. Les six plages d’offsets correspondent à Kafka. Les contrôles SQL ont trouvé 3 485 provenances distinctes, zéro doublon d’offset et zéro anomalie de métadonnées ou de payload.

La sélection External parcourt au plus 10 000 enregistrements source et filtre les dates du 1er janvier 2018 au 31 décembre 2019. Les actualités relues vont du 4 janvier 2018 au 27 décembre 2019. Les prix couvrent pour chaque symbole la séance de référence du 29 décembre 2017, 251 séances en 2018 et 252 en 2019, y compris les séances sans actualité.

| Symbole | News 2018 | News 2019 | Total News | Prix avec la séance de référence |
| --- | ---: | ---: | ---: | ---: |
| A | 71 | 87 | 158 | 504 |
| AAL | 68 | 108 | 176 | 504 |
| AAOI | 124 | 55 | 179 | 504 |
| AAP | 109 | 77 | 186 | 504 |
| ABBV | 137 | 129 | 266 | 504 |
| **Total** | **509** | **456** | **965** | **2 520** |

La séance du 2 janvier 2020 est disponible dans les cinq CSV. Elle reste hors du lot de base et pourra être utilisée comme tampon si une actualité de fin de période doit y être rattachée. Bronze conserve l’horodatage source et Silver applique les règles d’alignement NYSE. [Règles d’alignement](docs/architecture/data_contracts.md#27-alignement-avec-les-séances-boursières)

#### 1. Préparer les services et isoler le contexte

Exécuter les commandes dans la même session PowerShell, depuis la racine du dépôt. Réutiliser les services du pilote s’ils tournent encore. Utiliser cette procédure pour un premier lot dans `/datalake/development`, avec des checkpoints neufs. Garder les deux topics libres de toute autre publication jusqu’à la réconciliation.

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

Les six lignes `topic:partition:offset` constituent le point de départ. Les offsets du pilote déjà présents seront ainsi exclus.

#### 2. Publier le lot approuvé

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

Vérifier les bilans `confirmés=965` et `confirmés=2520`, avec zéro échec ou message en attente. En cas d’arrêt partiel, préserver les six offsets initiaux et les bilans : relancer un producteur à l’identique peut publier des doublons.

#### 3. Écrire dans Bronze et réconcilier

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

Comparer les comptes et plages d’offsets Kafka et Parquet par partition. Vérifier qu’il y a autant d’offsets distincts que de lignes par partition et autant de provenances distinctes que de lignes par topic. Les deux compteurs d’anomalies doivent valoir zéro. Comparer la répartition annuelle au tableau ci-dessus, sans année nulle. Voir les [résultats détaillés dans le journal de réalisation](docs/report/journal_realisation.md#lot-de-développement-validé-jusquà-bronze).

## Silver — nettoyage des prix et des actualités

Silver relit le Bronze d’un contexte et publie deux tables Parquet partitionnées par année et mois. Exécuter Market en premier, puis News pour le même contexte. Le service `silver` a été construit, les **35 tests ont réussi** et l’exécution distribuée sur Spark Standalone et HDFS a été validée sur les deux pistes ci-dessous.

| Piste validée | Prix conservés | Actualités conservées | Correspondance News–Market |
| --- | ---: | ---: | ---: |
| Pilote · `/datalake/pilots/20261211-205645` | 1 | 1 | 1/1 |
| Développement · `/datalake/development` | 2 520 | 965 | 965/965 |

Les deux pistes totalisent zéro rejet et zéro doublon. Sur le lot de développement, les données HDFS et les exports d’Imane ont les mêmes schémas et zéro écart avec `EXCEPT ALL` dans les deux sens. Les 965 titres sont disponibles, avec des heures de publication indéterminées et des articles et résumés absents. Les pistes Final et Démonstration restent à valider. [Commandes, contrôles détaillés et limites](docs/architecture/silver_setup.md)

## Zeppelin — Spark ML en Scala

Le service `zeppelin` du profil `ml` réutilise Spark 3.5.1 depuis l’image locale et ouvre l’interface sur `http://127.0.0.1:8082`. Les intégrations Zeppelin–Spark et Zeppelin–HDFS ainsi que la persistance du notebook sont validées par le binôme. Le [guide d’intégration](docs/architecture/zeppelin_setup.md) donne les réglages, les tests et les six preuves locales.

```powershell
# Contrôler le modèle Compose Zeppelin, Spark et HDFS sans démarrer de service.
docker compose --env-file .env.example --profile ml --profile ingestion config --no-env-resolution --quiet
```

Commande documentée pour une reproduction ultérieure :

```powershell
# Démarrer les services ciblés à partir des images locales et conserver les conteneurs existants.
docker compose --env-file .env.example --profile ml --profile ingestion up -d --no-build --pull never --no-recreate namenode datanode zeppelin
```

### Classification du sentiment financier

Les deux approches ont été évaluées dans Zeppelin sur les mêmes 4 838 observations de Financial PhraseBank, réparties en 3 385 pour Train, 726 pour Validation et 727 pour Test. Le corpus préparé est disponible dans `/datalake/ml/sentiment_training/sentiment_training.parquet`.

| Modèle retenu par approche | Accuracy Test | Macro-F1 Test | Pipeline HDFS |
| --- | ---: | ---: | --- |
| Spark ML classique · `FINAL_T9` | 78,54 % | 73,53 % | `/datalake/models/sentiment_classifier/` |
| FinBERT + Spark ML · `LR_unweighted` | 81,71 % | 78,26 % | `/datalake/models/finbert_sparkml_v1/` |

FinBERT alimente Gold à partir des titres Silver. Ces scores mesurent la performance sur Financial PhraseBank. Les notebooks Zeppelin conservent leurs sorties et la documentation détaille les matrices, les limites et la configuration Spark NLP. [Résultats et notebooks](docs/architecture/sentiment_modeling.md) · [Configuration reproductible](docs/architecture/zeppelin_setup.md#reproduire-la-configuration-finbert)

### Prédiction sur les titres Silver

Le traitement Scala recharge le pipeline sauvegardé et prépare une prédiction par actualité dans `silver/sentiment_predictions` sous la racine sélectionnée. Le binôme a validé 965 prédictions FinBERT en Développement, toutes rattachées à une séance. [Procédure de prédiction](docs/architecture/sentiment_prediction.md)

## Gold — sentiment journalier et analyse financière

L’agrégation du sentiment en Développement est validée. Elle a publié **518 lignes journalières**, conservé **965 actualités** et relevé zéro anomalie en **47,5 secondes**. Le score de la table est `avg_sentiment_score`. [Guide du sentiment journalier](docs/architecture/daily_sentiment.md)

Le Gold final est validé en Développement. La publication Parquet Snappy a conservé **2 520 observations**, dont **518 avec actualités**, pour **965 actualités** au total. Les cinq rendements indisponibles correspondent aux premières séances. Les contrôles Spark SQL ont réussi après un traitement de **88,9 secondes**. [Commandes PowerShell et contrôles finaux](docs/architecture/financial_analytics.md)

## Indexation Elasticsearch

Le job PySpark lit Gold par partition, envoie les documents via la Bulk API et vérifie l’instantané avant de basculer l’alias du contexte. L’alias `financial-daily-analysis-development` expose **2 520 documents et 28 champs** dans Elasticsearch 8.17.3. [Préparation des images sur un poste vierge](docs/architecture/elasticsearch_indexing.md#préparer-les-images-sur-un-poste-vierge) · [Commandes et requêtes de contrôle](docs/architecture/elasticsearch_indexing.md)

## Dashboard Kibana

**Financial Analytics Dashboard** réunit quatre KPI, sept graphiques et les filtres Company, Has News et période. **Financial Analytics - Company Details** présente le tableau par entreprise et possède un lien de retour. Les deux pages réutilisent la Data View Développement et la période du **29/12/2017 au 31/12/2019**. [Vue principale](http://localhost:5601/app/dashboards#/view/3f79cdfa-431d-512a-98c7-154dc028dddc) · [Détail par entreprise](http://localhost:5601/app/dashboards#/view/ada410b3-a028-51ab-99c9-cefa9c8d9e50) · [Création, import et export](docs/architecture/kibana_dashboard.md)

Le contexte **Development** est validé de la collecte FNSPID aux deux dashboards. La couverture médiatique est de **20,56 %**, avec **518 séances avec actualités** et **2 002 sans actualité**. Les contextes **Final** et **Demo** disposent de chemins et d’alias dédiés et restent à valider de bout en bout.

## Academic Context

- **Institution:** National School of Applied Sciences, El Jadida (ENSAJ)
- **Engineering Program:** Computer Engineering and Emerging Technologies
- **Specialization:** Big Data & Artificial Intelligence
- **Module:** Big Data
- **Academic Year:** 2026–2027

## Authors

- Yasmina BADI
- Imane KOUZBOUR
