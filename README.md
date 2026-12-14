# Financial Analytics

**Data lake financier distribué et analyse des sentiments des actualités financières**

Projet Big Data combinant données boursières historiques, actualités financières, traitements distribués, apprentissage automatique et visualisation interactive.

## Présentation du projet

Financial Analytics met en œuvre une architecture Medallion sur HDFS pour intégrer les données boursières OHLCV et les actualités financières historiques. Le projet utilise Kafka pour le rejeu des données, Spark pour les traitements distribués, Spark ML pour la classification des sentiments, Elasticsearch pour l’indexation et Kibana pour l’exploration analytique.

L’objectif est d’étudier les relations entre le sentiment des actualités financières et les variations boursières, sans établir de lien causal ni prétendre prédire les cours futurs.

## Architecture du système

```mermaid
flowchart TD
    P[Prix historiques - FNSPID] --> K[Apache Kafka]
    N[Actualités historiques - FNSPID] --> K
    K --> B[Bronze - Données brutes Parquet]
    B --> S[Silver - Nettoyage et validation]
    S --> M[Données boursières]
    S --> T[Titres des actualités]
    F[Financial PhraseBank] --> Z[Zeppelin - Entraînement et évaluation]
    Z --> L[Pipeline FinBERT et Spark ML sauvegardé]
    L --> I[Prédiction des sentiments]
    T --> I
    I --> A[Gold - Agrégation journalière des sentiments]
    A --> G[Gold - Analyse financière]
    M --> G
    G --> E[Elasticsearch]
    E --> D[Dashboards Kibana]
```

Les trois couches Medallion utilisent HDFS et Parquet. Docker Compose assure le déploiement de l’infrastructure conteneurisée. Les données historiques sont rejouées dans Kafka et ingérées avec Spark Structured Streaming. Les transformations ultérieures et les prédictions sont exécutées en mode batch.

| Couche | Rôle |
| --- | --- |
| Bronze | Conservation des messages Kafka originaux, de leur provenance et de leurs offsets |
| Silver | Standardisation des schémas, validation, déduplication et alignement des actualités sur les séances boursières |
| Gold | Agrégation des sentiments et enrichissement des observations boursières par des indicateurs financiers |
| Restitution | Publication des documents Gold via les alias Elasticsearch et visualisation dans Kibana |

## Technologies utilisées

| Technologie | Version / rôle |
| --- | --- |
| Apache Kafka | 3.7.2 — ingestion |
| Apache Spark | 3.5.1 — Structured Streaming, SQL et ML |
| Apache Hadoop / HDFS | 3.3.6 — stockage distribué |
| Apache Parquet | Stockage colonnaire avec compression Snappy |
| Apache Zeppelin | 0.12.1 — expérimentations Scala et Spark ML |
| Spark NLP | 5.5.3 — représentations contextuelles FinBERT |
| Elasticsearch et Kibana | 8.17.3 — indexation et visualisation |
| Docker et Docker Compose | Infrastructure conteneurisée |
| Python, Scala et JupyterLab | Traitement, expérimentation et analyse exploratoire |

## Sources de données

| Jeu de données | Utilisation |
| --- | --- |
| [FNSPID](https://huggingface.co/datasets/Zihan1004/FNSPID) — prix boursiers | Données OHLCV journalières historiques issues de fichiers CSV locaux |
| FNSPID — `All_external.csv` | Lecture distante bornée des actualités historiques, sans téléchargement intégral du fichier |
| [Financial PhraseBank](https://huggingface.co/datasets/takala/financial_phrasebank) | Classification supervisée des sentiments financiers |

Le rejeu des actualités utilise la révision FNSPID `61ab7ca49a0511401068ed1b2b25185aca744812`. Les notebooks Jupyter documentent les études préliminaires et l’analyse exploratoire. Voir [les sources des données](docs/references/data_sources.txt).

## Machine Learning

Le corpus Financial PhraseBank préparé contient 4 838 observations : 3 385 pour l’entraînement, 726 pour la validation et 727 pour le test. Les expérimentations comparent les représentations textuelles classiques de Spark ML aux représentations contextuelles de FinBERT associées aux classificateurs Spark ML. La pondération des exemples selon le consensus des annotateurs a également été étudiée.

| Modèle retenu | Accuracy sur le test | Macro-F1 sur le test |
| --- | ---: | ---: |
| Spark ML classique — `FINAL_T9` | 78,54 % | 73,53 % |
| FinBERT + Spark ML — `LR_unweighted` | **81,71 %** | **78,26 %** |

Le pipeline FinBERT retenu utilise une régression logistique et améliore le Macro-F1 de 4,73 points de pourcentage par rapport à l’approche classique. FinBERT est utilisé comme extracteur de caractéristiques gelé, sans réentraînement de bout en bout.

Le pipeline sauvegardé dans `/datalake/models/finbert_sparkml_v1` est réutilisé pour prédire les sentiments des titres Silver. Les métriques d’évaluation concernent Financial PhraseBank, et non les actualités FNSPID non annotées.

## Résultats du pipeline validé

Le contexte **Development** a été validé de bout en bout sur cinq entreprises (`A`, `AAL`, `AAOI`, `AAP`, `ABBV`), pour la période 2018–2019, avec la séance de référence du 29 décembre 2017.

| Indicateur | Résultat observé |
| --- | ---: |
| Entreprises | 5 |
| Observations boursières | 2 520 |
| Actualités / prédictions de sentiment | 965 |
| Prédictions positives / neutres / négatives | 69 / 864 / 32 |
| Agrégats journaliers par entreprise et séance | 518 |
| Observations avec actualités | 518 |
| Observations sans actualité | 2 002 |
| Couverture médiatique | 20,56 % |
| Documents Elasticsearch | 2 520 |
| Champs indexés | 28 |

Les 965 actualités ont été conservées lors de l’agrégation et de l’enrichissement. Une jointure gauche préserve les séances sans actualité : leurs compteurs d’actualités valent zéro et leurs mesures de sentiment restent nulles. Les cinq observations de référence ne disposent ni d’un cours de clôture précédent ni d’un rendement journalier.

Sur ce lot, la prédiction a duré 343 secondes, l’agrégation journalière 47,5 secondes et l’enrichissement financier 88,9 secondes.

## Dashboards interactifs

Deux dashboards Kibana reliés permettent de filtrer les résultats par entreprise, présence d’actualités et période :

- [Financial Analytics Dashboard](http://localhost:5601/app/dashboards#/view/3f79cdfa-431d-512a-98c7-154dc028dddc) : quatre KPI et sept graphiques portant sur les cours, les rendements, les tendances boursières, les sentiments et le volume d’actualités.
- [Financial Analytics - Company Details](http://localhost:5601/app/dashboards#/view/ada410b3-a028-51ab-99c9-cefa9c8d9e50) : tableau récapitulatif détaillé par entreprise.

Ces liens locaux nécessitent une instance Kibana active contenant les objets sauvegardés correspondants. Le dépôt comprend l’[export NDJSON Development](dashboards/kibana/financial-analytics-development.ndjson), qui contient 17 objets sauvegardés. Pour restaurer les dashboards, ouvrir Kibana, accéder à **Stack Management → Saved Objects → Import**, puis importer ce fichier NDJSON. Les données doivent être préalablement indexées sous l’alias `financial-daily-analysis-development`.

## Structure du dépôt

```text
Financial-Analytics/
├── docker/                 # Configuration et dépendances des conteneurs
├── docker-compose.yml      # Infrastructure et profils de services
├── .env.example            # Modèle de configuration de l’environnement
├── notebooks/              # Analyse exploratoire et notebooks Zeppelin
├── src/
│   ├── producers/          # Producteurs Kafka historiques
│   ├── streaming/          # Ingestion Kafka vers Bronze
│   ├── processing/         # Transformations Silver et Gold
│   ├── ml/                 # Préparation du corpus et prédiction
│   └── indexing/           # Publication Elasticsearch
├── dashboards/kibana/      # Export des objets sauvegardés
├── tests/                  # Tests unitaires et d’intégration
├── docs/
│   ├── guides/
│   │   └── execution_guide.md
│   └── references/
│       └── data_sources.txt
├── .gitignore
└── README.md
```

## Installation et prise en main

### Prérequis

- Git, Docker Desktop et Docker Compose.
- PowerShell pour les commandes documentées.
- Fichiers CSV locaux des prix FNSPID et corpus Financial PhraseBank.
- Espace disque et mémoire suffisants pour Spark, HDFS, Kafka et ELK.

Cloner le dépôt et préparer l’environnement :

```powershell
git clone https://github.com/Yasmina-Badi03/Financial-Analytics.git
cd Financial-Analytics
Copy-Item .env.example .env
```

Un accès au dépôt est nécessaire si celui-ci est privé. Les clés API sont uniquement requises pour les notebooks préliminaires de faisabilité des API. Les jeux de données, les modèles binaires entraînés et les caches locaux ne sont pas versionnés.

Vérifier la configuration Compose :

```powershell
docker compose --env-file .env.example --profile "*" config --quiet
```

Préparer les images Docker et les jeux de données en suivant le guide ci-dessous avant de démarrer les services. Certains services utilisent `pull_policy: never` et nécessitent des images disponibles localement. Le pipeline ML sauvegardé doit être préparé ou restauré dans HDFS avant la prédiction.

### Exécution du pipeline

Suivre le [guide d’exécution complet](docs/guides/execution_guide.md) : préparation des services, ingestion Kafka et Bronze, transformations Silver, entraînement dans Zeppelin, prédiction FinBERT, agrégation et enrichissement Gold, indexation Elasticsearch et visualisation Kibana.

Pour garantir la reproductibilité, respecter la révision des sources, les symboles, les dates, les chemins HDFS et les offsets Kafka documentés. Préserver les checkpoints et les instantanés déjà publiés ; ne pas relancer les producteurs dans un contexte existant sans vérifier son état.

## Validation et documentation

Le projet comprend des tests unitaires, des contrôles de schémas, une réconciliation des offsets Kafka, des contrôles de qualité des données, une évaluation des modèles, des vérifications de conservation des données Gold et des contrôles du mapping et des documents Elasticsearch.

- [Guide d’exécution](docs/guides/execution_guide.md)
- [Références techniques](docs/references/)
