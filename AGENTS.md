# AGENTS.md

## Contexte et objectif

Financial-Analytics est un projet académique réalisé en binôme en dernière année du cycle ingénieur Big Data & IA à l’ENSA El Jadida, dans le cadre du module Big Data (2026–2027). Le projet construit un Data Lake financier pour analyser les prix boursiers et les actualités financières, classifier le sentiment des titres et étudier son association avec les variations du marché. Le README présente les objectifs, le pipeline cible et le lancement de JupyterLab. Les contrats de données font référence pour les champs, types, clés, règles de qualité et chemins HDFS. [Architecture](README.md#architecture) · [Contrats de données](docs/architecture/data_contracts.md)

## Règles de travail

- Communiquer en français. Examiner les fichiers existants et le contrat concerné avant toute modification.
- Travailler par étapes et attendre la validation du binôme avant de passer à l’étape suivante. Réutiliser les étapes déjà validées sans les refaire.
- Privilégier un script par responsabilité, des fonctions simples et un enchaînement lisible. Mutualiser les comportements réellement communs sans multiplier les classes et fichiers utilitaires. Préserver l’intégrité des données, la provenance et le signalement des erreurs.
- Réaliser les travaux d’ingestion sur `feature/data-engineering`. Obtenir une autorisation explicite avant tout commit, push ou changement de branche.
- Les décisions et les opérations Git/GitHub relèvent de la responsable du dépôt. Le travail d’Imane est intégré à partir des fichiers qu’elle transmet.
- Ajouter un commentaire explicatif avant chaque bloc de code ou de commandes présenté et avant chaque partie importante du code. Privilégier des solutions simples, reproductibles et adaptées à un PC disposant de 4 CPU, d’environ 8 Go de RAM et d’un espace disque limité.
- Garder l’exécution du projet dans Docker Desktop sous Windows. Utiliser les profils Compose selon les services nécessaires. Garder les scripts shell en LF, conformément à `.gitattributes`.
- Les variables API de `.env.example` servent à reproduire les études préliminaires. Garder leurs valeurs dans `.env`, hors du code, des sorties de notebooks, des journaux et de Git.
- Garder les datasets, captures, schémas PowerPoint et résultats générés hors de Git. Conserver les captures et présentations localement pour le rapport et la soutenance. Conserver les données sources intactes. Obtenir une autorisation explicite avant toute suppression, tout déplacement ou renommage de fichier, et avant toute suppression de conteneur, volume, image ou donnée.

## Livrables académiques obligatoires

1. Une capture ou un dossier illustrant les installations et configurations des outils.
2. Un dépôt GitHub contenant le code, les fichiers de configuration, les instructions d’exécution et une description détaillée du projet.
3. Une vidéo de démonstration de 10 minutes maximum.
4. Un rapport sous forme de tutoriel décrivant les étapes suivies, les difficultés rencontrées et les résultats obtenus.
5. Un dossier de références contenant les documentations officielles, articles, ouvrages et sources des datasets.

Après chaque étape importante, actualiser [le journal de réalisation](docs/report/journal_realisation.md) pour le rapport sous forme de tutoriel. Consigner les décisions et leurs raisons, les difficultés significatives et leur résolution, les commandes, les fichiers, les résultats réellement obtenus et les limites. Distinguer ce qui est réalisé, testé, validé sur preuve ou confirmation explicite, et planifié. Indiquer le contenu et le chemin des captures utiles, les conserver hors de Git, mettre à jour `docs/references/` et relever les fonctionnalités à montrer dans la vidéo. Compléter le README avec les commandes dont le statut d’exécution est connu.

## Infrastructure et environnement

| Composant | Configuration dans le dépôt |
| --- | --- |
| Python et JupyterLab | L’image locale est construite sur `python:3.11.9-slim`, avec JupyterLab 4.3.5 et les dépendances EDA épinglées dans `docker/python/requirements.txt`. Profil `data`, interface `localhost:8888`, datasets montés en lecture seule sous `/app/datasets`. |
| Kafka | Kafka 3.7.2, un nœud KRaft combinant broker et contrôleur, profil `ingestion`. Adresse interne `kafka:9092`, accès depuis Windows `localhost:29092`. Le service `kafka-init` crée `market-data` et `financial-news` avec trois partitions et un facteur de réplication de 1. La création automatique est désactivée. Volume `kafka-data`, rétention de 72 h et 512 Mio par partition. |
| HDFS | Hadoop 3.3.6, un NameNode et un DataNode, réplication de 1, profil `ingestion`. Adresse interne `hdfs://namenode:9000`. Les volumes `namenode-data` et `datanode-data` conservent les métadonnées et les blocs. Le NameNode est formaté au démarrage seulement si son fichier `current/VERSION` est absent. |
| Spark | Spark 3.5.1 Standalone, un Master à `spark://spark-master:7077` et un Worker configuré avec 2 cœurs et 2 Go. Profils `ingestion` et `ml`. Scala 2.12 est la version retenue pour le connecteur Spark–Kafka. |
| Zeppelin | Zeppelin 0.12.1, service `financial-zeppelin` dans le profil `ml`, interface `127.0.0.1:8082`, volume `zeppelin-notebooks`. Montage de Spark 3.5.1 en lecture seule depuis l’image locale. Interpréteur Scala en mode client sur Spark Standalone, configuration HDFS réutilisée. |
| Elasticsearch et Kibana | Services 8.17.3 opérationnels dans le profil `analytics`. Elasticsearch est accessible depuis Docker à `elasticsearch:9200` et depuis Windows à `127.0.0.1:9200`. Kibana est accessible depuis Windows à `127.0.0.1:5601`. |

## Pipeline et conventions de données

- **Collecte historique.** Deux flux FNSPID. Market rejoue progressivement les CSV de prix locaux vers `market-data`, avec `source=fnspid`. News lira progressivement `All_external.csv` depuis Hugging Face, sans copie intégrale locale, vers `financial-news`, avec `source=fnspid_external`. Le symbole standardisé sert de clé Kafka. Nasdaq, Finnhub et Twelve Data relèvent des études préliminaires conservées.

- **Responsabilités Medallion.** Les producers collectent et transportent les valeurs sources sous `raw_payload`, avec des métadonnées de provenance. Bronze conserve le message et le contenu original, sans nettoyage métier. Silver réalise les conversions et la standardisation, le traitement des valeurs manquantes, la déduplication et les contrôles de qualité. Un prix, un volume ou une date inutilisable ne suffit pas à écarter une observation pendant l’ingestion. Journaliser et comptabiliser les erreurs techniques avec une référence à l’origine quand elle est disponible.
- **Bronze.** Spark Structured Streaming consomme Kafka et écrit en Parquet dans `/datalake/final/bronze/market_data` et `/datalake/final/bronze/financial_news`, avec la provenance et les informations originales prévues au contrat.
- **Silver.** Nettoyer, valider et dédupliquer les prix dans `/datalake/final/silver/market_data` avec la clé `(symbol, date)`. Conserver `adjusted_close` à `null` lorsqu’il est indisponible et signaler les volumes à zéro sans les écarter automatiquement. Pour `/datalake/final/silver/financial_news`, dédupliquer par `(symbol, url)` ou, en l’absence d’URL, par symbole, titre normalisé et date de publication. Utiliser des horodatages UTC et conserver la date locale de publication. Calculer `trading_date` en Silver selon le calendrier du marché américain et le fuseau `America/New_York`. Laisser l’heure de publication indéterminée lorsque seule la date est connue. Partitionner les prix par année et mois de séance et les actualités par année et mois de publication.
- **Sentiment.** Préparer Financial PhraseBank en batch, indépendamment de Kafka. Conserver les ensembles Train, Validation et Test distincts et sélectionner les configurations selon le macro-F1 de Validation. Le pipeline classique `FINAL_T9` est la référence. Le traitement Scala autonome recharge le pipeline FinBERT + Spark ML `LR_unweighted` sous `/datalake/models/finbert_sparkml_v1/` et publie dans `silver/sentiment_predictions` sous la racine du contexte. La clé est `(news_id, model_version)`. La prédiction en Développement est validée. [Protocole ML](docs/architecture/sentiment_modeling.md) · [Exécution de la prédiction](docs/architecture/sentiment_prediction.md)
- **Gold et restitution.** Agréger les prédictions par symbole et séance pour une seule version du modèle dans `gold/daily_sentiment` sous la racine du contexte. Enrichir les prix par jointure gauche sur le symbole et la séance dans `gold/financial_analytics`. Calculer le rendement journalier seulement à partir de séances NYSE consécutives et de prix comparables. Préserver les séances sans actualité avec des compteurs à zéro et des scores à `null`. Indexer un document par symbole et séance avec un identifiant `<symbole>_<date>`. Publier un instantané vérifié par contexte sous l’alias `financial-daily-analysis-development`, `financial-daily-analysis-final` ou `financial-daily-analysis-demo`. [Guide Gold](docs/architecture/financial_analytics.md) · [Guide d’indexation](docs/architecture/elasticsearch_indexing.md)
- **Kibana.** Réutiliser la Data View de l’alias exact du contexte et son champ temporel `date`. Créer et exporter les deux pages liées via les API Kibana Saved Objects. Conserver quatre KPI et sept graphiques sur la vue principale et le tableau sur la page de détail. Réserver `--update-layout` aux mises à jour autorisées des objets du contexte. [Guide des dashboards](docs/architecture/kibana_dashboard.md)

## Contextes d’exécution

Réutiliser les mêmes producteurs Python et les mêmes scripts Spark. Configurer la sélection des données, le périmètre Kafka et les destinations pour chaque contexte.

| Contexte | Racine HDFS | Objectif |
| --- | --- | --- |
| Pilote technique | `/datalake/pilots/<identifiant>` | Un prix et une actualité pour vérifier le trajet jusqu’à Silver. |
| Développement (`development`) | `/datalake/development` | Lot cohérent validé de la collecte aux deux dashboards Kibana. |
| Final (`final`) | `/datalake/final` | Volume plus important pour produire les résultats. Validation de bout en bout à réaliser. |
| Démonstration (`demo`) | `/datalake/demo` | Petit volume cohérent pour la vidéo de dix minutes maximum. Validation de bout en bout à réaliser. |

Chaque contexte regroupe ses couches, ses checkpoints par topic et ses plages d’offsets par partition. Les chemins de couche ci-dessus illustrent le contexte final. Le corpus et les artefacts ML sous `/datalake/ml/` ainsi que les modèles sous `/datalake/models/` sont communs aux contextes. Pour Bronze, choisir le contexte par `--root`, qui vaut `hdfs://namenode:9000/datalake/final` par défaut. Lire uniquement les chemins de couche du contexte choisi. En reprise, garder la même racine et les mêmes checkpoints. Les offsets transmis par `--start-offsets` s’appliquent à la création du checkpoint.

Les deux topics Kafka sont partagés. Pour un nouveau pilote ou lot de développement, relever les offsets avant et après sa publication, lancer `availableNow` sans publication concurrente et rapprocher les offsets Parquet de la plage attendue. Exécuter les contextes successivement. Avant de reprendre un checkpoint existant, vérifier que les offsets suivants appartiennent toujours au même contexte. L’isolation des exécutions Kafka concurrentes et l’orchestration simple relèvent d’une étape ultérieure. Pour Silver, définir la même racine explicite pour Market et News, dans cet ordre. [Guide Silver](docs/architecture/silver_setup.md)

## État du dépôt au 14 décembre 2026

- `docker/` contient les configurations Python et HDFS, le script d’initialisation Kafka et le driver Silver. `tests/integration/` contient les scripts Spark–Kafka et Spark–HDFS. Les producteurs résident dans `src/producers/`, le script Bronze dans `src/streaming/kafka_to_bronze.py` et les jobs Silver et Gold dans `src/processing/`. La préparation de Financial PhraseBank est dans `src/ml/prepare_sentiment_training.py`.
- Inventaire local vérifié et validé : 7 702 fichiers, 3 034 826 976 octets alloués sur disque (2,83 Gio). Chaque volume ci-dessous a été recompté sur les fichiers présents.
- Les notebooks `01_stock_price_eda.ipynb`, `02_stock_news_eda.ipynb` et `03_sentiment_eda.ipynb` documentent les analyses terminées. Les références EDA sont d’environ 29,7 millions d’observations de prix, 20 000 actualités échantillonnées (les 10 000 premières de chacun des deux fichiers) et 4 838 phrases après nettoyage pour le sentiment. Le taux initial de correspondance prix–actualités de 74,31 % s’applique à cet échantillon. Recalculer les indicateurs sur les données effectivement ingérées.
- Les sorties enregistrées de `00_api_feasibility.ipynb` montrent HTTP 200 pour Finnhub `company-news` et Twelve Data `time_series` avec `interval=1day` sur AAPL. Le test Finnhub `stock/candle` a reçu HTTP 403, dans cette étude de faisabilité. `00_environment_check.ipynb` regroupe les vérifications du conteneur Jupyter.
- Spark–Kafka et Spark–HDFS ont été validés précédemment selon le binôme et l’historique Git. Le premier script lit un topic de test et affiche les messages dans la console. Le second écrit puis relit des données fictives en Parquet. La persistance HDFS après redémarrage reste à vérifier.
- Zeppelin 0.12.1 réutilise l’image Spark 3.5.1 en lecture seule. La configuration Compose a été validée statiquement. Le binôme a confirmé les intégrations Zeppelin–Spark et Zeppelin–HDFS et la persistance du notebook. Les six PNG ont été retrouvés localement. Voir le [guide Zeppelin](docs/architecture/zeppelin_setup.md).
- Les producers historiques sont organisés en trois scripts métier. Market lit les CSV locaux et News lit External à une révision explicite. Le build, les 19 tests unitaires et les deux dry-runs ont réussi dans Docker. News a lu External depuis Hugging Face. Le pilote a confirmé la livraison réelle d’un message par topic.

- Le benchmark enregistré dans `04_remote_news_eda.ipynb` compare les 50 000 premières lignes d’External et de Nasdaq. Les mesures justifient le choix d’External et concernent les préfixes observés. L’ancienne sélection de 21 symboles et 127 982 observations de prix reposait sur les deux échantillons locaux.
- Pilote validé le 11 décembre 2026 dans `/datalake/pilots/20261211-205645`. Un prix et une actualité pour `A` le 5 juin 2020 ont été confirmés en partition 2 à l’offset 0 sur chaque topic. Les deux lignes relues en Parquet ont conservé les données brutes et les métadonnées. La relance avec les mêmes checkpoints a donné une relecture identique.
- Bronze développement validé le 11 décembre 2026 dans `/datalake/development`. Les 965 actualités External et les 2 520 prix pour `A`, `AAL`, `AAOI`, `AAP` et `ABBV` correspondent aux confirmations Kafka et aux six plages d’offsets, avec zéro doublon technique et zéro anomalie de métadonnées ou de payload lors de la relecture SQL. Le lot couvre 2018–2019 et conserve les séances sans actualité ainsi que la séance du 29 décembre 2017 pour chaque symbole. La séance du 2 janvier 2020 reste un tampon éventuel hors du lot. Les 21 tests Docker ont validé le producteur News avec `--max-source-records`.
- Silver validé sur Pilote et Développement avec le driver Docker et 35 tests réussis. Le pilote conserve un prix et une actualité. Le développement conserve 2 520 prix et 965 actualités, avec zéro rejet, zéro doublon, 965 correspondances avec les prix et zéro écart par rapport aux exports transmis. Final et Démonstration restent à valider. [Résultats Silver](docs/architecture/silver_setup.md#résultats-validés)

- Phase ML terminée. Les deux approches Zeppelin partagent 3 385 observations Train, 726 Validation et 727 Test. Les matrices enregistrées confirment un macro-F1 Test de 73,53 % pour `FINAL_T9` et de 78,26 % pour FinBERT `LR_unweighted`. Les deux modèles, le cache préentraîné et les embeddings sont présents dans HDFS. Conserver les sorties des deux exports de référence dans `notebooks/zeppelin/` et les neuf captures ML localement. Le binôme a confirmé les 965 prédictions FinBERT et leur agrégation Gold en 518 lignes en Développement. [Clôture ML](docs/report/journal_realisation.md#entraînement-et-validation-dans-zeppelin)
- Development est validé de bout en bout. L’alias conserve 2 520 observations et 965 actualités, avec 518 séances avec actualités et 2 002 sans actualité, soit 20,56 % de couverture. Les deux dashboards Kibana ont été vérifiés et exportés avec leurs références. Final et Demo restent à valider. [Résultats Gold](docs/report/journal_realisation.md#enrichissement-financier-gold) · [Dashboards Kibana](docs/architecture/kibana_dashboard.md)

### Volumes locaux vérifiés

| Dataset | Fichiers | Octets alloués | Observations et période | Statut |
| --- | ---: | ---: | --- | --- |
| FNSPID prix | 7 693 CSV | 2 960 242 520 | 29 677 722 observations du 02/01/1962 au 28/12/2023 | Dossier `full_history` présent. Exhaustivité vis-à-vis de l’archive d’origine invérifiable localement. |
| FNSPID actualités External | 1 CSV | 2 351 104 | 10 000 articles du 29/04/2009 au 10/06/2020 | Échantillon des 10 000 premières lignes selon le notebook d’extraction. |
| FNSPID actualités Nasdaq | 1 CSV | 69 525 504 | 10 000 articles du 07/10/2009 au 16/12/2023 | Échantillon des 10 000 premières lignes selon le notebook d’extraction. |
| Financial PhraseBank | 7 fichiers, dont 5 de données | 2 707 848 | 4 846 lignes dans `all-data.csv`. Période indéterminable, faute de date. | Les quatre niveaux prévus dans la documentation locale v1.0 sont présents. |

Les deux échantillons d’actualités occupent ensemble 71 876 608 octets (68,55 Mio). Toutes les dates des CSV de prix et d’actualités ont pu être lues. Les fichiers PhraseBank à 50 %, 66 %, 75 % et 100 % contiennent respectivement 4 846, 4 217, 3 453 et 2 264 lignes et se recouvrent. Le fichier à 50 % contient 4 840 couples phrase–étiquette distincts.

## Écarts documentaires et points à préciser

- `notebooks/EDA Jupyter/00_extract_news_sample.ipynb` extrait les deux échantillons et écrit les CSV dans son répertoire courant. L’EDA et l’ancien prototype News lisaient les échantillons dans `/app/datasets/stock_news/`. Ce dossier est monté en lecture seule dans Jupyter et dans le service des producers.
- `tests/integration/test_spark_kafka.py` lit `test-spark-kafka`. Le script d’initialisation crée seulement les deux topics du pipeline, et la création automatique est désactivée. Rejouer ce test sur une installation vierge demande de préparer le topic de test et ses messages, et de fournir le connecteur Spark–Kafka au job. Le dépôt ne fournit pas de commande de lancement pour ces tests. Le test HDFS utilise le mode `overwrite` sur `/datalake/test_spark`.
- Le Dockerfile Python concerne l’environnement Jupyter. Le client Kafka est épinglé dans l’image dédiée sous `docker/producers/`. Le profil `ml` inclut Spark et Zeppelin. HDFS reste dans `ingestion`, à activer pour reproduire l’accès au Data Lake depuis Zeppelin.
- Les exemples Kafka montrent l’enveloppe de transport et `raw_payload`. Bronze conserve les informations originales, dont les variantes des résumés FNSPID. Silver suit les règles de déduplication, de sélection du résumé et d’alignement des dates documentées dans les contrats.
