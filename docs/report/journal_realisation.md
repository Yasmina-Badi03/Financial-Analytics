# Journal de réalisation — Financial-Analytics

Projet de dernière année du cycle ingénieur Big Data & IA, ENSA El Jadida, 2026–2027. Ce journal suit l’ordre des travaux connu à la clôture de la préparation. Les dates précises de certaines séances restent à compléter à partir des notes du binôme. Les commandes dites **documentées** sont des procédures de reproduction. Les **résultats observés** proviennent d’une sortie enregistrée, d’un contrôle local ou d’un test identifié. Un résultat **confirmé par le binôme** est mentionné comme tel. Les étapes **planifiées** seront complétées lorsqu’elles auront été réalisées.

## 1. Sujet et objectifs

Construire un Data Lake capable de rapprocher les prix boursiers journaliers et le sentiment des actualités historiques. Le résultat analytique attendu est une ligne par symbole et séance avec des indicateurs de marché et de sentiment. La visualisation explorera leurs associations. Le protocole analytique ne vise pas à attribuer une causalité. Le [README](../../README.md) présente le projet.

## 2. Analyse des exigences

Le flux de transport doit conserver l’observation, sa provenance et les champs source. Le Data Lake doit séparer la collecte, la qualité et les agrégats pour pouvoir relire les données et expliquer les décisions de transformation. La classification utilise les titres, disponibles dans l’export sélectionné. Les cinq livrables académiques sont rappelés dans [AGENTS.md](../../AGENTS.md). Les [contrats](../architecture/data_contracts.md) décrivent les champs, clés et règles par couche.

## 3. Planification

Ordre reconstitué d’après les notebooks, l’historique Git et les validations du binôme : environnement et exploration, contrats, Kafka, HDFS, Spark, Zeppelin, socle des producers, puis choix de la source distante. Plusieurs études ont avancé en parallèle. Les travaux suivants commencent par un pilote historique borné, puis la validation de Bronze et la mise en œuvre de Silver. La préparation des données d’entraînement et la comparaison des modèles sont indépendantes de Kafka. Gold et la restitution viennent après la prédiction.

## 4. Contraintes qui orientent la conception

Le projet tourne sous Docker Desktop sur un poste de quatre cœurs, avec environ 8 Go de RAM disponibles pour Docker et un stockage limité. Le choix d’un broker KRaft, d’un NameNode, d’un DataNode et d’un seul Worker Spark limite les processus simultanés. Les profils Compose permettent d’activer les services selon le test. Le délai du projet et le coût mesuré de lecture des actualités ont conduit à retenir un seul export et à repousser Elasticsearch et Kibana après Gold. La mémoire et le disque du pilote restent à mesurer sous charge avant d’augmenter le volume.

## 5. Étude et sélection des sources

Les trois entrées du périmètre définitif sont les CSV locaux FNSPID pour les prix, l’export historique distant `All_external.csv` pour les actualités et Financial PhraseBank pour l’entraînement. Les essais API et les études Nasdaq sont gardés pour restituer le chemin de décision. Le benchmark a montré qu’External fournissait les titres et les métadonnées utiles avec des transferts nettement inférieurs sur le préfixe étudié. Voir la comparaison à l’étape 12 et les références [prix](../references/stock_price_source.txt), [actualités](../references/stock_news_source.txt) et [sentiment](../references/sentiment_training_source.txt).

## 6. Préparation et organisation des données

Les fichiers locaux sont montés en lecture seule dans Jupyter et dans le service des producers. L’inventaire a compté directement les lignes présentes. Les périodes indiquent les dates extrêmes observées.

| Entrée locale | Résultat vérifié | Usage |
| --- | --- | --- |
| `datasets/stock_price/full_history/` | 7 693 CSV, 29 677 722 observations, du 02/01/1962 au 28/12/2023, 2 960 242 520 octets alloués | Source des prix. L’exhaustivité vis-à-vis de l’archive distante reste invérifiable à partir des seuls fichiers locaux. |
| `datasets/stock_news/stock_news_sample.csv` | 10 000 lignes, du 29/04/2009 au 10/06/2020 | Étude préliminaire External. |
| `datasets/stock_news/nasdaq_news_sample.csv` | 10 000 lignes, du 07/10/2009 au 16/12/2023 | Étude préliminaire Nasdaq. |
| `datasets/sentiment_training/` | 4 846 lignes dans `all-data.csv` et quatre fichiers de consensus. Les fichiers ne portent pas de date. | Corpus d’entraînement. Les niveaux de consensus se recouvrent. |

Les échantillons ont été constitués par lecture distante partielle dans [le notebook d’extraction](../../notebooks/EDA%20Jupyter/00_extract_news_sample.ipynb). Les commandes initiales de téléchargement et d’extraction de l’archive historique de prix restent à compléter si le binôme souhaite les reproduire dans le rapport. Le catalogue `notebooks/eda_results/price_catalog.parquet` dérive de l’inventaire des prix. Il permet de relire les bornes et nombres d’observations par symbole sans rescanner les CSV. Une règle Git ciblée préserve son usage local.

## 7. Configuration Docker

Prérequis documentés : Docker Desktop sous Windows, Compose et les images des services concernés. [docker-compose.yml](../../docker-compose.yml) décrit les profils `data` pour Jupyter, `ingestion` pour Kafka, HDFS et Spark, `producers` pour le client Python, et `ml` pour Spark et Zeppelin. `financial-network` fournit les noms internes. Les interfaces exposées le sont sur la boucle locale. Les volumes Kafka, HDFS et Zeppelin portent les données qui doivent survivre à un arrêt.

Contrôles statiques effectués lors de la configuration. Ils vérifient les modèles Compose sans lancer de conteneur.

```powershell
# Contrôler les profils Kafka et producers avec les variables d’exemple.
docker compose --env-file .env.example --profile ingestion --profile producers config --no-env-resolution --quiet

# Contrôler les profils Spark, Zeppelin et HDFS avec les variables d’exemple.
docker compose --env-file .env.example --profile ml --profile ingestion config --no-env-resolution --quiet
```

Preuves conservées : `docs/captures/01_Docker/01_environment.png` et `docs/captures/01_Docker/02_docker_desktop.png`. La présence d’une configuration valide ne démontre pas à elle seule l’interopérabilité en exécution.

## 8. Organisation Git et GitHub

Le travail d’ingestion est réalisé sur `feature/data-engineering`. L’historique local documente notamment les contrats (`87b0545`), Kafka (`8097b08`), HDFS (`8dc3181`) et Spark (`bd590a2`). Le dépôt conserve le code, les configurations, les notebooks et les documents. Les données sources, captures, secrets et artefacts générés restent locaux. Les scripts shell utilisent des fins de ligne LF selon `.gitattributes`. L’état du dépôt GitHub et les dates des premières opérations Git restent à compléter si nécessaires au rapport.

```powershell
# Examiner la branche, les modifications et les repères de l’historique local.
git --no-optional-locks status --short --branch
git log -5 --oneline
```

Ces commandes ont servi à l’audit du dépôt. Le périmètre d’un futur commit doit être relu, particulièrement pour les fichiers partagés entre plusieurs étapes.

## 9. Installation et configuration de JupyterLab

La configuration utilise Python 3.11.9 et les versions épinglées de [docker/python/requirements.txt](../../docker/python/requirements.txt). Le [Dockerfile](../../docker/python/Dockerfile) et le service `jupyter` préparent l’environnement d’exploration. Le [notebook de contrôle](../../notebooks/EDA%20Jupyter/00_environment_check.ipynb) enregistre les vérifications de bibliothèques et d’accès aux données. Preuves : `docs/captures/02_JupyterLab/01_dockerfile.png`, `02_docker_compose.png` et `03_jupyterlab_environment.png` dans ce même dossier.

```powershell
# Reproduire le démarrage JupyterLab décrit dans le README.
docker compose --profile data up -d jupyter
```

L’interface est documentée à `http://localhost:8888/lab`. La construction d’une nouvelle image dépend de la disponibilité locale des couches et des dépendances. Les sorties enregistrées des notebooks attestent des analyses déjà réalisées.

## 10. Analyses exploratoires

- **Prix** : [01_stock_price_eda.ipynb](../../notebooks/EDA%20Jupyter/01_stock_price_eda.ipynb). Deux ordres d’en-tête avec les mêmes colonnes ont été identifiés, dont `volume` en deuxième position pour 5 705 fichiers et en dernière position pour 1 988. La lecture du prototype associe les cellules aux noms d’en-tête. Les dates contrôlées lors de l’inventaire sont toutes lisibles.
- **Actualités locales** : [02_stock_news_eda.ipynb](../../notebooks/EDA%20Jupyter/02_stock_news_eda.ipynb). Les deux préfixes de 10 000 lignes ont fourni 14 862 rapprochements au sens du notebook, soit 74,31 %. Une vérification ultérieure de la sélection combinée a trouvé 30 symboles, 21 avec un CSV de prix, pour 127 982 observations de prix sans filtre de date. Ces résultats appartiennent au périmètre des deux échantillons. Les indicateurs du pipeline final seront recalculés sur External ingéré.
- **Sentiment** : [03_sentiment_eda.ipynb](../../notebooks/EDA%20Jupyter/03_sentiment_eda.ipynb). Le passage exploratoire de 4 846 à 4 838 observations comprend six doublons exacts et deux annotations conflictuelles écartées. Les fichiers de consensus donnent des niveaux de 50 à 100. Les comparaisons dans Zeppelin sont documentées dans la [section ML](#entraînement-et-validation-dans-zeppelin).

Les notebooks et leurs sorties constituent la preuve des résultats. Aucune nouvelle EDA distante exhaustive n’est nécessaire avant le pilote.

## 11. Faisabilité des API

[00_api_feasibility.ipynb](../../notebooks/EDA%20Jupyter/00_api_feasibility.ipynb) enregistre HTTP 200 pour `company-news` de Finnhub et pour `time_series` de Twelve Data avec `interval=1day` sur AAPL. L’essai Finnhub `stock/candle` renvoie HTTP 403. Ces réponses attestent du comportement des requêtes testées, avec leurs autorisations et paramètres. La décision de travailler sur l’historique FNSPID place ces deux API parmi les études préliminaires. Les valeurs des clés restent hors de Git.

## 12. Comparaison distante External–Nasdaq

Le [notebook d’EDA distante](../../notebooks/EDA%20Jupyter/04_remote_news_eda.ipynb) a d’abord vérifié l’accès aux deux exports et la lecture par blocs. La cellule de comparaison utilise `Requests` en mode streaming, cinq chunks de 10 000 lignes par source et `usecols=["Date", "Stock_symbol"]`. La durée couvre la lecture et le traitement du préfixe. Le volume est celui obtenu par `response.raw.tell()`. La mémoire maximale vient de `memory_usage(deep=True)` sur les chunks projetés.

| Mesure enregistrée | External | Nasdaq |
| --- | ---: | ---: |
| Observations lues | 50 000 | 50 000 |
| Temps | 15,18 s | 866,28 s |
| Débit | 3 294,88 lignes/s | 57,72 lignes/s |
| Volume lu par le flux HTTP | 11,25 Mio | 345,75 Mio |
| Symboles distincts | 176 | 38 |
| Mémoire du plus gros chunk projeté | 1,34 Mio | 1,35 Mio |

Dans les données étudiées, Nasdaq contient des articles complets et plusieurs résumés. External fournit les titres et les métadonnées qui suffisent à l’entrée du modèle. La durée, le volume transféré et les contraintes de délai et de stockage justifient External comme seule source d’actualités. Le nombre de symboles décrit les préfixes lus. La durée et la mémoire du futur pipeline avec conservation de toutes les cellules restent à mesurer. La taille issue des métadonnées HTTP décrit le fichier annoncé, sans mesurer un téléchargement intégral.

## 13. Conception Medallion

Deux flux historiques convergent vers Kafka, puis Bronze, Silver, Gold et la restitution. Bronze conserve la valeur Kafka, la provenance et les cellules source. Silver applique la projection métier, les règles de qualité, la déduplication et l’alignement sur les séances. Gold agrège les prédictions puis enrichit les prix avec une jointure gauche. Une voie indépendante prépare Financial PhraseBank, compare les modèles Scala dans Zeppelin et sauvegarde le modèle. Le modèle intervient ensuite dans la prédiction sur les titres Silver. La séparation permet de réentraîner ou de modifier les règles métier en relisant les données enregistrées. Le diagramme PowerPoint reste local pour la soutenance. [Architecture du pipeline](../../README.md#architecture)

## 14. Contrats de données

Les [contrats](../architecture/data_contracts.md) fixent les deux topics, les clés Kafka et les formats. Pour les prix, la clé métier Silver est `(symbol, date)`. Pour les actualités, la déduplication privilégie `(symbol, url)` avec une clé de repli documentée. Les prédictions sont versionnées par `(news_id, model_version)`. Gold conserve les jours sans actualité avec compteurs à zéro et scores nuls. Les schémas métier restent stables après le recentrage sur External. L’heure réelle des dates à minuit, la gestion des doublons contradictoires et les métadonnées stables de reprise distante devront être testées sur le flux.

## 15. Installation et configuration Kafka

Kafka 3.7.2 fonctionne en KRaft avec un broker. [init-topics.sh](../../docker/kafka/init-topics.sh) initialise `market-data` et `financial-news`, trois partitions par topic et un facteur de réplication de 1. Le broker est à `kafka:9092` pour les conteneurs et `localhost:29092` pour Windows. Le volume `kafka-data`, une rétention de 72 h et un plafond de 512 Mio par partition bornent l’usage du disque. Ces limites imposent de suivre le retard du consommateur pendant le rejeu. Configurations et clients de test existants sont illustrés dans `docs/captures/03_Kafka/`, notamment `04_kafka_topics.png`, `05_kafka_producer_consumer.png` et `06_kafka_persistence.png`. Les références du client et des paramètres sont dans [kafka_producers.md](../references/kafka_producers.md).

Commandes de reproduction lorsque les images sont disponibles localement :

```powershell
# Démarrer le broker avec son service d’initialisation puis lister les topics.
docker compose --env-file .env.example --profile ingestion up -d --no-build --pull never --no-recreate kafka-init
docker compose --env-file .env.example --profile ingestion exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

## 16. Installation et configuration Hadoop HDFS

Le NameNode et le DataNode utilisent Hadoop 3.3.6, la réplication 1 et l’adresse `hdfs://namenode:9000`. [core-site.xml](../../docker/hadoop/core-site.xml) définit le système par défaut et [hdfs-site.xml](../../docker/hadoop/hdfs-site.xml) les chemins de données. Compose monte des volumes distincts pour les métadonnées et les blocs. Le formatage initial est conditionné à l’absence du fichier `current/VERSION` du NameNode. Les preuves locales se trouvent sous `docs/captures/04_Hadoop_HDFS/`, notamment `04_hdfs_read_write_test.png` et `05_hdfs_medallion_structure.png`. Le contrôle de persistance HDFS après un arrêt complet reste à confirmer.

Commandes de contrôle après le démarrage de HDFS :

```powershell
# Vérifier l’état du DataNode et afficher l’arborescence du Data Lake si elle existe.
docker compose --env-file .env.example --profile ingestion exec namenode /opt/hadoop/bin/hdfs dfsadmin -report
docker compose --env-file .env.example --profile ingestion exec namenode /opt/hadoop/bin/hdfs dfs -ls /datalake
```

## 17. Installation et configuration Spark

Spark Standalone 3.5.1 utilise un Master à `spark://spark-master:7077` et un Worker annoncé à deux cœurs et 2 Go. Les services montent les XML Hadoop, ce qui permet aux jobs distribués d’atteindre HDFS. Le connecteur Kafka du premier test correspond à Spark 3.5.1 et Scala 2.12. Les fichiers de test et la version de Spark sont les repères pour documenter une future commande reproductible du job Bronze. Voir `docs/captures/05_Spark/01_spark_installation.png`, `02_spark_configuration.png` et `03_spark_cluster_running.png`.

Commandes de contrôle après le démarrage de Spark :

```powershell
# Contrôler l’état des services et la version de la distribution dans le Master.
docker compose --env-file .env.example --profile ingestion ps spark-master spark-worker
docker compose --env-file .env.example --profile ingestion exec spark-master /opt/spark/bin/spark-submit --version
```

## 18. Installation et configuration Zeppelin

Zeppelin 0.12.1 utilise un montage en lecture seule de `/opt/spark` depuis l’image locale Spark 3.5.1. Le modèle versionné [interpreter-setting.json](../../docker/zeppelin/interpreter-setting.json) configure le driver en mode client et un seul exécuteur. Le service réutilise les XML Hadoop et conserve les notes sur un volume. L’écart de version Python entre les deux images a conduit à retenir Scala Spark ML. Le montage direct réutilise la distribution et le cluster existants. Le [guide Zeppelin](../architecture/zeppelin_setup.md) contient les commandes Docker, les paramètres mémoire, les permissions et les six chemins de capture. Les [références Zeppelin](../references/zeppelin.md) documentent les options utilisées.

## 19. Tests d’intégration entre les technologies

| Test | Résultat et preuve | Limite |
| --- | --- | --- |
| Spark–Kafka | Validation précédente documentée par `bd590a2` et [le script](../../tests/integration/test_spark_kafka.py). Structured Streaming lit `test-spark-kafka` et affiche le résultat. | Le topic de test et le connecteur doivent être préparés sur une installation vierge. La commande exacte exécutée reste à compléter. |
| Spark–HDFS | Écriture puis relecture de Parquet documentées par `bd590a2` et [le script](../../tests/integration/test_spark_hdfs.py). | Le test utilise son chemin dédié et le mode overwrite. |
| Zeppelin–Spark | Succès confirmé par le binôme. [Test Scala](../../tests/integration/zeppelin_spark.scala) et `docs/captures/06_Zeppelin/05_zeppelin_spark_integration.png`. | Le test vérifie le cluster et le chargement de Spark ML. Les modèles restent à entraîner. |
| Zeppelin–HDFS et notebook | Écriture/relecture HDFS et persistance du notebook confirmées par le binôme. [Test Scala HDFS](../../tests/integration/zeppelin_hdfs.scala) et `docs/captures/06_Zeppelin/06_zeppelin_hdfs_integration.png`. | La persistance de la note concerne son volume Zeppelin. |

Le pilote présenté ci-dessous a ensuite vérifié la conservation des données à travers les producteurs, Kafka et Bronze.

## 20. Préparation et simplification des producers

L’ancien socle à six fichiers a validé 19 tests et les dry-runs locaux Market, External et Nasdaq. Les notes [du socle](../architecture/producers_setup.md), [Market](../architecture/fnspid_market_replay.md) et [News](../architecture/fnspid_news_replay.md) conservent ces résultats historiques.

La refactorisation retient trois scripts dans `src/producers/`. `market_producer.py` lit les CSV locaux. `news_producer.py` ouvre le CSV distant à une révision explicite. `kafka_producer.py` partage la configuration, la sérialisation et les confirmations. Le moteur de rejeu générique et la classe de configuration ont été retirés après validation du binôme.

Le flux distant est lu par blocs de 64 Kio. Le lecteur préserve les fins de ligne des champs cités. Un essai en mémoire a montré qu’un lecteur texte branché directement sur la réponse urllib3 pouvait signaler une fermeture avant de restituer ses lignes en mémoire. Le lecteur actuel utilise `iter_content()` puis assemble les lignes physiques avant de les donner au parseur CSV. La provenance est stable à fichier local inchangé pour Market et à révision distante identique pour News. Après interruption, la relance repart du début de la sélection. Les messages déjà confirmés peuvent être rejoués.

Les cellules restent dans `raw_payload`. Seul le symbole de transport est standardisé. Le plafond de message reste à 900 000 octets. Une erreur technique arrête le rejeu avec une provenance dans les journaux. La file est vidée même lors d’une interruption, et le bilan sépare messages confirmés, échoués et en attente.

**Exécuté** : 19 tests unitaires sous Python 3.11.9, dry-run de deux prix AAPL et lecture de deux articles jusqu’à la fin d’une réponse HTTP en mémoire via Requests et urllib3 sous Python 3.14.4. Les tests couvrent la coupure réseau simulée, le CSV multiligne et les confirmations Kafka simulées. Le producer News exige les en-têtes `Stock_symbol`, `Date` et `Article_title`. Les valeurs vides restent conservées. La présence d’External au SHA `61ab7ca49a0511401068ed1b2b25185aca744812` a été vérifiée sur Hugging Face. Les sorties Docker du 11 décembre 2026 ont confirmé le build de l’image `financial-analytics-producers:1.0` (29,9 s), les 19 tests unitaires (0,113 s) et les deux dry-runs. Market et News ont chacun sélectionné deux enregistrements, avec zéro message mis en file. La lecture d’External depuis le conteneur est ainsi vérifiée. Le pilote technique a ensuite validé la livraison au broker et l’écriture Bronze. Les commandes sont dans le [README](../../README.md#validation-dans-docker-après-autorisation).

## 21. Difficultés techniques et résolutions

| Difficulté constatée | Solution appliquée ou décision | Résultat à compléter |
| --- | --- | --- |
| Deux dispositions de colonnes dans les prix | Faire correspondre les cellules aux noms d’en-tête. | Rejeu de prix validé dans Docker pour le pilote et le lot de développement. |
| Accès inégal aux endpoints API | Documenter les requêtes et les réponses, puis retenir un pipeline historique FNSPID. | Aucun test API n’est requis pour le pipeline cible. |
| Volume très différent des exports d’actualités | Comparer les préfixes avec la même méthode, puis retenir External pour les titres et le transfert mesuré. | Mesurer les performances de bout en bout avec toutes les cellules conservées. |
| Données brutes atypiques ou messages volumineux | Conserver les anomalies métier, distinguer les échecs techniques et signaler tout dépassement sans troncature. | Confirmer le traitement des erreurs et le rapprochement des compteurs. |
| Compatibilité Zeppelin–Spark et budget mémoire | Monter Spark directement depuis l’image locale et exécuter Scala sur le cluster existant. | Les deux expérimentations ML ont abouti sur cette infrastructure. Aucun benchmark de ressources n’a été établi. |

## Étape Bronze — implémentation et validation

Le script `src/streaming/kafka_to_bronze.py` lance deux requêtes Kafka indépendantes avec checkpoints HDFS distincts. Le schéma de transport conserve les octets originaux. `raw_payload_extracted` rend visibles les problèmes d’extraction du contenu. L’écriture append utilise Parquet Snappy et le jour d’ingestion Bronze UTC. Le pilote emploie `availableNow`. En continu, les requêtes utilisent des micro-lots de 30 secondes.

La [documentation du connecteur](https://archive.apache.org/dist/spark/docs/3.5.1/structured-streaming-kafka-integration.html) confirme la dépendance Scala 2.12 pour Spark 3.5.1 et le protocole compatible Kafka 3.7.2. Le [protocole](../../README.md#pilote-borné-après-autorisation) cible un prix et une actualité pour `A` le 5 juin 2020. Le prix est présent dans `A.csv` et l’actualité figure dans le notebook External. Relever les offsets avant les publications puis rapprocher les confirmations, les offsets Kafka et les lignes relues dans un préfixe HDFS séparé.

Validation locale exécutée sous Python 3.11.9 avec Spark simulé : les deux modes, les destinations et checkpoints, la sélection des offsets et quatre entrées CLI invalides ont été contrôlés.

### Résultats du pilote, confirmés par le binôme

Pilote validé le 11 décembre 2026 : un prix et une actualité pour `A` le 5 juin 2020, confirmés en partition 2 à l’offset 0 sur chacun des topics. Dans `/datalake/pilots/20261211-205645`, `availableNow` a donné une ligne Parquet par topic, zéro payload non extrait, et des valeurs brutes et métadonnées préservées. La relance avec les mêmes checkpoints a produit une relecture SQL identique, sans duplication supplémentaire.

### Lot de développement validé jusqu’à Bronze

Le recomptage de l’échantillon External et la vérification des CSV de prix ont retenu cinq symboles (`A`, `AAL`, `AAOI`, `AAP` et `ABBV`) sur 2018–2019. Les 965 actualités attendues se répartissent en 509 en 2018 et 456 en 2019. La dernière correspondance locale se trouve au rang 8 767. Les cinq séries de prix couvrent les mêmes 503 séances, auxquelles s’ajoute la séance de référence du 29 décembre 2017 par symbole. L’attendu est de 2 520 prix, y compris les séances sans actualité. La séance du 2 janvier 2020 est disponible dans les cinq CSV et reste un tampon éventuel hors du lot de base. L’échantillon local ne contient aucune actualité du 31 décembre 2019 pour ces symboles. Bronze conservera les dates brutes. Le rattachement aux séances sera traité en Silver.

L’option facultative `--max-source-records 10000` borne la lecture avant filtrage. Les 21 tests unitaires ont réussi dans Docker, sans Kafka ni accès distant. Les [commandes de développement](../../README.md#développement--lot-cohérent-20182019) utilisent une seule passe `availableNow` après les deux publications. La racine `/datalake/development` et ses checkpoints sont distincts du pilote. Les offsets ont été relevés avant et après le lot.

Le 11 décembre 2026, le binôme a confirmé 965 actualités et 2 520 prix publiés dans Kafka, sans échec ni message en attente. Spark a écrit un micro-lot News de 965 lignes et trois micro-lots Market de 1 000, 1 000 et 520 lignes. Les quatre écritures et les checkpoints ont été confirmés. Les offsets finaux Spark correspondaient à ceux de Kafka, le retard était nul pour les deux requêtes et le processus a terminé avec le code 0.

| Topic | Partition | Lignes confirmées et relues | Premier offset | Dernier offset inclus |
| --- | ---: | ---: | ---: | ---: |
| `financial-news` | 0 | 442 | 0 | 441 |
| `financial-news` | 1 | 365 | 0 | 364 |
| `financial-news` | 2 | 158 | 1 | 158 |
| `market-data` | 0 | 1 008 | 0 | 1 007 |
| `market-data` | 1 | 1 008 | 0 | 1 007 |
| `market-data` | 2 | 504 | 1 | 504 |

Spark SQL a relu 3 485 lignes Parquet. Les six plages correspondaient aux relevés Kafka et aucun triplet topic, partition, offset n’était dupliqué. Le premier essai du contrôle de provenance a échoué à l’analyse SQL, car les branches `CASE` renvoyaient des structures aux champs différents. La correction construit une seule structure avec `named_struct` et place le `CASE` dans le champ de position. La relecture corrigée a confirmé 965 provenances News et 2 520 provenances Market distinctes, zéro anomalie de métadonnées et zéro anomalie de `raw_payload` comparé au JSON original conservé dans `kafka_value`.

| Symbole | Actualités 2018 | Actualités 2019 | Prix 2017 | Prix 2018 | Prix 2019 |
| --- | ---: | ---: | ---: | ---: | ---: |
| A | 71 | 87 | 1 | 251 | 252 |
| AAL | 68 | 108 | 1 | 251 | 252 |
| AAOI | 124 | 55 | 1 | 251 | 252 |
| AAP | 109 | 77 | 1 | 251 | 252 |
| ABBV | 137 | 129 | 1 | 251 | 252 |
| **Total** | **509** | **456** | **5** | **1 255** | **1 260** |

Les actualités relues vont du 4 janvier 2018 au 27 décembre 2019. Les prix couvrent le 29 décembre 2017, puis du 2 janvier au 31 décembre en 2018 et en 2019. Les cinq symboles attendus sont présents dans chaque flux et aucune date n’est indéterminée. La séance de janvier 2020 reste hors du lot. Le rattachement des actualités aux séances sera traité en Silver.

Pour le rapport, les sorties à retenir sont le rapprochement des six plages d’offsets et le contrôle SQL des volumes, métadonnées et payloads. Dans la vidéo, montrer les compteurs Kafka puis la relecture d’un message brut et de son offset dans Bronze.

## Stratégie retenue — un pipeline, quatre contextes

Le binôme a retenu quatre contextes documentés dans [AGENTS.md](../../AGENTS.md#contextes-dexécution) : pilote technique (`/datalake/pilots/<identifiant>`), développement (`/datalake/development`), final (`/datalake/final`) et démonstration (`/datalake/demo`). Le pilote porte sur un prix et une actualité. Le développement et la démonstration utilisent chacun un petit volume cohérent. L’exécution finale utilisera un volume plus important après validation complète.

La revue du code confirme les filtres de symboles, de dates et de volume des producteurs, la révision explicite d’External, et la séparation des sorties et checkpoints Bronze par `--root` et par topic. Avec un checkpoint neuf, `--start-offsets` fixe le départ par partition. `availableNow` borne chaque requête aux offsets disponibles au démarrage. La reprise utilise l’état déjà enregistré dans le checkpoint.

Les topics partagés et l’absence de borne de fin explicite imposent de contrôler le périmètre des lots : exécuter successivement, sans publication concurrente, puis vérifier les plages Kafka avant et après publication et les offsets écrits en Parquet. Une reprise après la publication d’un autre contexte demande de contrôler le périmètre avant de relancer. L’isolation concurrente et l’orchestration restent à étudier. Le pilote technique, sa reprise et le lot de développement jusqu’à Bronze sont validés.

### Organisation HDFS par contexte

La revue de l’interface HDFS a montré que les dossiers de couche du scénario final se trouvaient au même niveau que les contextes de développement et de pilote. Après validation du binôme, chaque contexte a reçu une racine distincte sous `/datalake`. Le script Bronze utilise désormais `/datalake/final` par défaut. L’option `--root` sélectionne les autres contextes et conserve leurs chemins de données et de checkpoints.

Le 11 décembre 2026, WebHDFS a confirmé que `bronze`, `silver`, `gold`, `models` et `checkpoints` étaient vides à la racine. Les cinq répertoires ont été retirés avec l’option non récursive. Après l’opération, la racine contenait `development` et `pilots`. Les résumés HDFS des deux contextes validés étaient identiques avant et après la réorganisation. La racine `/datalake/final` a ensuite été créée vide pour rendre ce contexte visible dans l’interface HDFS. Les couches et checkpoints seront créés lors de l’exécution. La racine `demo` reste prévue pour la démonstration.

Un test local avec Spark simulé a vérifié les chemins Parquet et les checkpoints des deux flux pour les quatre contextes.

### Intégration du code Silver

Les deux jobs du binôme ont été intégrés sous `src/processing/` avec leurs tests. Le driver ponctuel Silver réutilise Spark 3.5.1 et Python 3.8. News vérifie la publication de Market avant de lire son Bronze. Les corrections distinguent date seule, minuit conventionnel External et horodatage fiable. Pour une heure fiable, la date locale est dérivée à New York et l’alignement tient compte des clôtures NYSE. Un verrou par contexte et des renommages HDFS à destination exacte protègent les trois sorties de chaque run. Le guide donne la procédure de reprise et les commandes Docker. [Configuration et validation Silver](../architecture/silver_setup.md)

Les scripts et les Parquet de référence ont été transmis par Imane hors Git. La responsable du dépôt prend en charge la gestion Git et GitHub. La relecture initiale des exports et de l’archive Bronze a confirmé **25 partitions mensuelles Market** et 24 partitions News.

### Validation Silver sur Pilote et Développement

La validation confirmée couvre la construction de l’image Docker Silver, **35 tests réussis sur 35** et la publication distribuée sur Spark Standalone et HDFS. Dans `/datalake/pilots/20261211-205645`, Market et News ont chacun reçu et conservé une ligne. Le prix et l’actualité correspondent. Les deux flux comptent zéro rejet et zéro doublon.

Dans `/datalake/development`, Market a conservé 2 520 prix, soit 504 séances pour chacun des cinq symboles, du 29 décembre 2017 au 31 décembre 2019. Le bilan confirme zéro séance manquante dans les bornes observées, zéro rejet et zéro doublon. News a conservé 965 actualités du 4 janvier 2018 au 27 décembre 2019, avec zéro rejet et zéro doublon. Les 965 actualités ont un prix associé par symbole et séance. Trois publications hors séance ont été reportées à la séance suivante. Les 965 heures de publication sont indéterminées et les articles et résumés sont nuls. Tous les titres sont disponibles.

La comparaison Spark SQL a confirmé des schémas concordants de 12 colonnes pour Market et 13 pour News. Avec `EXCEPT ALL`, les quatre comparaisons entre les tables HDFS et les exports d’Imane ont renvoyé zéro ligne, dans les deux sens pour chaque table. Les pistes Final et Démonstration restent à valider. [Méthode de comparaison et interfaces aval](../architecture/silver_setup.md#comparaison-avec-les-parquet-transmis)

Pour le rapport, retenir les bilans Market et News et la sortie SQL présentant les quatre compteurs d’écarts à zéro. Pour la vidéo, montrer un exemple de report à la séance suivante ainsi que la correspondance avec le prix de cette séance.

### Préparation du corpus Financial PhraseBank

Le binôme a validé la préparation exécutée dans l’image Python du projet. Le script `src/ml/prepare_sentiment_training.py` lit les cinq sources en Latin‑1, utilise une clé temporaire pour le rapprochement et exporte le texte du CSV. Après contrôle des collisions et du consensus, les 4 846 lignes initiales donnent 4 838 observations. Six doublons exacts et deux annotations de niveau inférieur ont été écartés.

La relecture en lecture seule de `datasets/prepared/sentiment_training.parquet` a confirmé quatre colonnes, 2 871 observations neutres, 1 363 positives et 604 négatives. Les niveaux 50, 66, 75 et 100 comptent respectivement 627, 763, 1 189 et 2 259 observations. Le schéma est conforme et les clés texte sont uniques. Neuf tests ciblés ont réussi dans Docker, dont un test du bilan sur un corpus miniature. Le SHA-256 du Parquet existant est resté identique après la relecture.

La capture du bilan de préparation est disponible dans `docs/captures/pipeline ML Screens/01_training_dataset_preparation.png`. Elle montre les cinq sections, les distributions et la validation du Parquet.

### Dépôt du corpus d’entraînement dans HDFS

Le 12 décembre 2026, le binôme a validé le dépôt de Financial PhraseBank à `hdfs://namenode:9000/datalake/ml/sentiment_training/sentiment_training.parquet`. Ce corpus est réservé à l’expérimentation ML et utilise un emplacement commun aux contextes d’exécution.

Le NameNode répondait, un DataNode était actif et le Safe Mode était désactivé. Le fichier déposé contenait 387 479 octets. La comparaison des octets relus dans HDFS avec le Parquet local a confirmé le même SHA-256, `0C42AF8BC8C5096ADB5E59C0B0DD4D5FAFFB71C00DA97745BF2C9E779A06CB5F`. Les permissions étaient `644` pour `root/supergroup`. Les accès en lecture HDFS de `spark` et `zeppelin` ont été vérifiés.

La capture `docs/captures/pipeline ML Screens/02_training_dataset_hdfs.png` montre le chemin, la taille, les droits et le contrôle d’intégrité.

### Entraînement et validation dans Zeppelin

La note `02_Sentiment_Classification` a relu 4 838 lignes et quatre colonnes avec Spark Standalone. Les distributions correspondaient au corpus préparé, sans valeur obligatoire manquante ni doublon. La répartition stratifiée et déterministe a donné 3 385 observations Train, 726 Validation et 727 Test, sans texte partagé. Les affectations ont été sauvegardées pour que la note FinBERT utilise le même périmètre. Les classificateurs ont été ajustés sur Train et la sélection s’est faite par macro-F1 de Validation.

La comparaison classique de Logistic Regression, Naive Bayes et Random Forest a retenu `FINAL_T9`. Le modèle rechargé a reproduit les 727 prédictions de Test. L’approche FinBERT a extrait des vecteurs de 768 dimensions à partir du checkpoint gelé, puis comparé cinq configurations Spark ML. Le pipeline sauvegardé avec `LR_unweighted` a été rechargé et testé sur des exemples.

L’exécution distribuée de Spark NLP a nécessité des exclusions Maven pour conserver les bibliothèques Scala de Spark, ainsi que l’enregistrement explicite des JAR auprès du contexte Spark. Le notebook a confirmé le chargement des classes côté Worker. Le cache du checkpoint et les embeddings du corpus ont des destinations HDFS distinctes. [Paramètres et paragraphe Scala](../architecture/zeppelin_setup.md#reproduire-la-configuration-finbert)

La revue du 13 décembre 2026 a retrouvé les deux pipelines, les affectations et les embeddings dans HDFS et rapproché les matrices de confusion des sorties exportées. FinBERT atteint 78,26 % de macro-F1 sur Test, soit 4,73 points de plus que la référence classique. Ce résultat motive son choix pour les futures prédictions Silver qui alimenteront Gold. Le transfert sur les titres FNSPID reste à mesurer. [Méthodologie, matrices, limites et exports de référence](../architecture/sentiment_modeling.md)

Les neuf captures PNG ont été contrôlées dans `docs/captures/pipeline ML Screens/`, ignoré par Git.

| Capture | Preuve pour le rapport |
| --- | --- |
| `01_training_dataset_preparation.png` | Préparation, distributions et contrôles du Parquet. |
| `02_training_dataset_hdfs.png` | Chemin du corpus dans HDFS, droits et intégrité. |
| `03_dataset_split.png` | Effectifs et répartition des classes par ensemble. |
| `04_classical_models_comparison.png` | Comparaison des modèles classiques sur Validation. |
| `05_classical_model_evaluation.png` | Évaluation classique sur Test. |
| `06_finbert_models_comparison.png` | Comparaison des cinq configurations FinBERT sur Validation. |
| `07_finbert_model_evaluation.png` | Évaluation FinBERT sur Test. |
| `08_ml_approaches_comparison.png` | Comparaison sur le Test commun et matrice de FinBERT. |
| `09_trained_models_hdfs.png` | Présence des deux pipelines sauvegardés. |

### Préparation de la prédiction sur Silver

Le traitement Scala réutilise le modèle FinBERT sauvegardé et sélectionne la racine du contexte. Le compte `spark` dispose des droits d’écriture Silver contrôlés sur le pilote et le développement. Le job réconcilie les actualités et les prédictions avec leurs multiplicités. La projection mise en cache évite de recalculer les embeddings lors de ces contrôles, et le Parquet est relu avant son renommage sous le verrou partagé Silver.

L’inventaire du conteneur Zeppelin arrêté a confirmé 84 JAR Spark NLP et leurs dépendances, pour 590 965 212 octets. Le montage de l’image Spark dans Zeppelin empêche la copie directe du cache par `docker cp`. Un export Docker filtré en flux a transféré uniquement ces JAR vers Spark Master, sans archive sur le disque Windows. La taille et l’empreinte SHA-256 du cache de destination correspondent à l’inventaire source. Sur C:, l’espace libre mesuré était de 7,90 Gio avant la préparation et de 6,83 Gio après le transfert et les tests.

Le script et les tests synthétiques ont été compilés avec Scala dans l’image Spark existante. L’exécution en `local[1]` sur des données synthétiques s’est terminée en 61 secondes avec le code 0. Elle a validé les racines, les identifiants déterministes, les scores, la confiance et la détection d’écarts de cardinalité. Le binôme a ensuite confirmé les 965 prédictions FinBERT en Développement, dont 864 neutres, 69 positives et 32 négatives. Les 965 actualités ont une séance boursière associée. Pour la vidéo, montrer l’utilisation du modèle rechargé sur un titre et la relecture du lot Parquet. [Procédure et critères de validation](../architecture/sentiment_prediction.md)

### Implémentation du sentiment journalier Gold

Le script PySpark sélectionne une version du modèle, réconcilie les actualités uniques avec les totaux Gold et calcule les indicateurs par symbole et séance. Les actualités sans séance sont comptées puis exclues de l’agrégation. La relecture du staging vérifie le schéma, les partitions, les clés et les compteurs par classe avant la publication par renommage HDFS sans écrasement.

Les sept tests synthétiques ont réussi dans Spark 3.5.1 en `local[1]` en 66,878 secondes. Ils couvrent les ratios, la distribution du signe des scores, les doublons, les entrées invalides, les écarts de cardinalité, le lot vide après exclusion, le partitionnement Snappy et le refus d’écraser une sortie locale existante. Un contrôle WebHDFS en lecture seule a retrouvé le répertoire Silver des prédictions, confirmé l’accès en écriture de `spark` au contexte Développement et constaté l’absence de la destination Gold.

Le binôme a validé l’exécution de Développement sur HDFS. Elle a publié **518 agrégats journaliers**, conservé **965 actualités** et relevé **zéro anomalie** en **47,5 secondes**. La publication dans `/datalake/development/gold/daily_sentiment` a été vérifiée. Le champ réel utilisé pour le score journalier est `avg_sentiment_score`. Conserver le bilan publié et présenter dans la vidéo un exemple de regroupement de plusieurs actualités sur la même séance. [Commandes et contrôles de l’agrégation](../architecture/daily_sentiment.md)

### Enrichissement financier Gold

Le script réutilise le calendrier NYSE du driver Silver pour contrôler le résultat de `LAG`. Les lignes du 29 décembre 2017 restent dans l’instantané et servent de référence aux rendements du 2 janvier 2018. La jointure gauche conserve chaque observation boursière et distingue les séances sans actualité des séances à sentiment neutre. Le contrôle de prépublication rapproche les lignes relues avec les deux sources.

Les **sept tests synthétiques** ont réussi dans Spark 3.5.1 en `local[1]` en **197,554 secondes**. Le test de publication a relu les partitions locales de décembre 2017 et janvier 2018 et vérifié le refus d’une destination déjà présente.

Le binôme a validé la publication dans `/datalake/development/gold/financial_analytics`. Le traitement a duré **88,9 secondes** pour **2 520 observations de cinq symboles**, dont **518 avec actualités** et **2 002 sans actualité**. Il conserve **965 actualités** du modèle `finbert_sparkml_v1`. Les cinq rendements journaliers indisponibles correspondent aux premières séances. La période couvre le 29 décembre 2017 au 31 décembre 2019. Les 26 champs métier, les deux colonnes de partition, le Parquet Snappy et les contrôles Spark SQL ont été validés. [Commandes et critères Gold](../architecture/financial_analytics.md)

### Préparation de l’indexation Elasticsearch

Les requêtes en lecture seule ont confirmé Elasticsearch 8.17.3, un cluster vert à un nœud, zéro shard non assigné et l’absence d’index financier. L’espace disponible sur C: était de 8,12 Gio. Pour limiter la mémoire du driver, le traitement parcourt Gold par partition et envoie les documents via la Bulk API en lots bornés. La relecture `_mget` compare chaque document au JSON issu de Gold. Un alias propre à chaque contexte n’est mis à jour qu’après validation du mapping, du nombre de documents et des agrégations.

Les **12 tests** ont réussi dans le conteneur Spark Master en **21,323 secondes**, avec une projection Gold synthétique en Spark `local[1]` et des réponses HTTP simulées. La suite vérifie le mapping, les identifiants, les `NULL`, les limites de lot, les reprises, les échecs partiels et la bascule de l’alias après rapprochement.

L’alias `financial-daily-analysis-development` a ensuite été validé. La relecture Elasticsearch a retrouvé 2 520 documents sur cinq symboles, 518 séances avec actualités et 2 002 sans actualité. Les compteurs donnent 965 actualités, dont 69 positives, 864 neutres et 32 négatives. Le mapping réel comporte 28 champs. Pour le rapport, conserver le bilan de l’alias et des six volumes. [Commandes et contrôles Elasticsearch](../architecture/elasticsearch_indexing.md)

### Dashboard Kibana

Le tableau de bord Financial Analytics Dashboard a été créé avec les API Saved Objects de Kibana 8.17.3. L’import a confirmé 13 objets créés, dont neuf visualisations Lens et trois visualisations Vega. L’export NDJSON contient aussi la Data View Développement réutilisée. La période absolue enregistrée couvre le 29 décembre 2017 au 31 décembre 2019. Les contrôles Company et Has News portent sur `symbol` et `has_news`.

Elasticsearch a confirmé une couverture de 518 séances sur 2 520, 1 294 séances haussières, 1 211 baissières et 10 stables. La comparaison sentiment–rendement réunit 518 séances avec les deux mesures et calcule les moyennes par tranche de score. Conserver une capture du dashboard historique et, si nécessaire, une capture illustrant le filtrage par entreprise. [Guide Kibana et export](../architecture/kibana_dashboard.md)

La vérification dans Chrome a confirmé le rendu des 12 panneaux. Le filtre `AAL` affiche 504 observations et 176 actualités. Avec `Has News = true`, il affiche 115 observations pour les mêmes 176 actualités. La journée du 2 janvier 2018 affiche cinq observations et zéro actualité, avec des mesures de sentiment absentes. Ces résultats concordent avec les requêtes Elasticsearch correspondantes. La relance d’export a conservé la même empreinte SHA-256. Les sélections de validation étaient propres à la session du navigateur.

La mise en page de soutenance regroupe quatre KPI sur fond neutre et sept graphiques sur la vue principale. Le tableau est accessible via **Company details**. Dans Chrome à 1 920 × 1 080, le dernier graphique se termine à 909 pixels en plein écran Kibana et à 1 061 pixels avec la barre d’outils. Les axes, les légendes et les valeurs sont lisibles sans défilement de la page ni des panneaux. Les requêtes et les formules ont été comparées à l’export initial. Le nouvel export contient 17 objets avec les deux tableaux de bord, leurs liens et la Data View réutilisée. Les captures de la vue principale, du détail et du filtrage sont conservées localement dans `docs/captures/Pipeline ELK Screens/`. [Guide de reproductibilité](../architecture/kibana_dashboard.md)

La validation de Development couvre la collecte FNSPID, Bronze, Silver, les prédictions FinBERT, Gold, Elasticsearch et les deux dashboards Kibana. Le rapprochement final donne 2 520 séances pour 965 actualités. Les 518 séances avec actualités représentent 20,56 % du lot. Lors de la préparation de l’intégration Git, les références, l’export Kibana, les fichiers de configuration et les preuves locales ont été vérifiés. La procédure de préparation des images 8.17.3 sur un poste vierge est documentée. Les contextes Final et Demo restent à valider. [Préparation des images](../architecture/elasticsearch_indexing.md#préparer-les-images-sur-un-poste-vierge)

## 22. Étapes restant à réaliser et preuves à collecter

1. Valider séparément les lots Final et Démonstration et adapter le dashboard au contexte retenu pour la vidéo.
2. Pour la vidéo de dix minutes au maximum, montrer une lecture External bornée, une ligne brute Bronze, un report Silver à la séance suivante et une prédiction du modèle rechargé. Présenter ensuite l’enrichissement Gold et l’effet d’un filtre dans Kibana.

Le dossier de captures existant illustre les installations. Le dépôt GitHub accueillera le code, les configurations, le README et les procédures reproductibles. Ce journal est la base du rapport tutoriel. Le dossier [docs/references/](../references/) rassemble les références techniques et les sources de données. Mettre ce journal à jour à chaque validation importante.
