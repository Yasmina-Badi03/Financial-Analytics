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
- **Gold et restitution** : agréger le sentiment par symbole et séance, puis enrichir les observations boursières par jointure gauche. Elasticsearch et Kibana seront installés après la réalisation de Gold.

L’exécution du pipeline repose sur Docker Compose. Les [contrats de données](docs/architecture/data_contracts.md) et le [diagramme](docs/architecture/Financial-Analytics_Architecture.pptx) décrivent la cible. Le [journal de réalisation](docs/report/journal_realisation.md) distingue les résultats vérifiés des étapes à venir.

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

## Academic Context

- **Institution:** National School of Applied Sciences, El Jadida (ENSAJ)
- **Engineering Program:** Computer Engineering and Emerging Technologies
- **Specialization:** Big Data & Artificial Intelligence
- **Module:** Big Data
- **Academic Year:** 2026–2027

## Authors

- Yasmina BADI
- Imane KOUZBOUR