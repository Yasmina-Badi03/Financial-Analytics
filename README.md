# Financial Analytics

## Project Overview

Financial Analytics is a Big Data project designed to integrate financial market data and financial news into a unified data lake architecture.

The project aims to analyze financial news sentiment and explore its relationship with stock market movements through distributed data processing, machine learning, and interactive dashboards.

## Objectives

- Collect historical and recent financial market data and news.
- Implement distributed data ingestion using Apache Kafka.
- Build a Medallion Architecture (Bronze, Silver, and Gold).
- Process and store financial data using Apache Spark, HDFS, and Parquet.
- Train and compare financial sentiment classification models using Spark ML.
- Investigate consensus-based sample weighting for sentiment classification.
- Enrich stock market data with aggregated sentiment indicators.
- Create interactive financial dashboards using Elasticsearch and Kibana.

## Architecture

The proposed architecture follows the Medallion Architecture pattern:

- **Bronze Layer:** Raw financial data ingestion and storage.
- **Silver Layer:** Data cleaning, validation, standardization, and transformation.
- **Gold Layer:** Sentiment aggregation, financial data enrichment, and analytical datasets.

The entire infrastructure is designed to run in a containerized environment using Docker Compose.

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

## Data Sources

| Source | Description |
|---|---|
| [FNSPID](https://huggingface.co/datasets/Zihan1004/FNSPID) | Historical stock prices and financial news |
| [Financial PhraseBank](https://www.kaggle.com/datasets/ankurzing/sentiment-analysis-for-financial-news) | Labeled financial sentiment dataset |
| [Finnhub](https://finnhub.io/) | Recent financial news |
| [Twelve Data](https://twelvedata.com/) | Recent stock market data |

## Getting Started

### Prerequisites

- Docker Desktop
- Docker Compose
- Git

### Environment Configuration

Create a `.env` file based on `.env.example` and configure the required API credentials.

API keys and large datasets are excluded from version control.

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