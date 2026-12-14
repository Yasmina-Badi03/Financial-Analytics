# Indexation Elasticsearch de Gold

PySpark lit la table Parquet `gold/financial_analytics` et vérifie la clé `(symbol, date)` avant l’indexation. Le driver parcourt les partitions avec `toLocalIterator` sans préchargement. Il envoie la Bulk API native avec `urllib` et `json` de la bibliothèque standard Python. Cela réutilise l’image Spark 3.5.1 existante et limite la mémoire du driver à une partition et un lot en cours de traitement. Les lots contiennent au plus 200 documents par défaut et 1 Mio de NDJSON. [Bulk API Elasticsearch 8.17](https://www.elastic.co/guide/en/elasticsearch/reference/8.17/docs-bulk.html)

| Contexte | Racine HDFS | Alias Elasticsearch stable |
| --- | --- | --- |
| Développement | `/datalake/development` | `financial-daily-analysis-development` |
| Final | `/datalake/final` | `financial-daily-analysis-final` |
| Démonstration | `/datalake/demo` | `financial-daily-analysis-demo` |

Le mapping `dynamic: strict` couvre les **26 champs métier et les 2 colonnes de partition**. `date` est une date ISO et `processing_timestamp` un horodatage ISO UTC. Les volumes et les compteurs sont des `long`, les années et mois des `integer`, et les indicateurs et les mesures des `double`. Les catégories, les symboles, les sources et les versions sont des `keyword`. `has_news` est un booléen. L’index physique possède un shard primaire et zéro replica. Les `NULL` restent des `null` explicites dans `_source` et sont visibles comme valeurs absentes dans les requêtes `exists`. [Contrat](data_contracts.md#69-indexation-dans-elasticsearch) · [Mapping dynamique](https://www.elastic.co/guide/en/elasticsearch/reference/8.17/dynamic.html) · [Valeurs nulles](https://www.elastic.co/guide/en/elasticsearch/reference/8.17/null-value.html)

## Préparer les images sur un poste vierge

Ouvrir Docker Desktop en mode conteneurs Linux et exécuter les commandes depuis la racine du dépôt. Les services du profil `analytics` utilisent `pull_policy: never` et attendent les images locales Elasticsearch et Kibana **8.17.3**. Cette étape prépare les images et valide Compose sans lancer d’indexation. [Configuration Docker Compose](https://docs.docker.com/reference/compose-file/services/#pull_policy) · [Elasticsearch avec Docker](https://www.elastic.co/guide/en/elasticsearch/reference/8.17/docker.html) · [Kibana avec Docker](https://www.elastic.co/guide/en/kibana/8.17/docker.html)

```powershell
# Télécharger les images officielles épinglées dans Compose.
docker pull docker.elastic.co/elasticsearch/elasticsearch:8.17.3
if ($LASTEXITCODE -ne 0) { throw 'Téléchargement Elasticsearch 8.17.3 en échec.' }
docker pull docker.elastic.co/kibana/kibana:8.17.3
if ($LASTEXITCODE -ne 0) { throw 'Téléchargement Kibana 8.17.3 en échec.' }

# Vérifier la présence des images locales et la configuration du profil Analytics.
docker image inspect --format '{{json .RepoTags}}' docker.elastic.co/elasticsearch/elasticsearch:8.17.3 docker.elastic.co/kibana/kibana:8.17.3
if ($LASTEXITCODE -ne 0) { throw 'Images Analytics indisponibles localement.' }
docker compose --env-file .env.example --profile analytics config --quiet
if ($LASTEXITCODE -ne 0) { throw 'Configuration Compose Analytics invalide.' }
```

Pour démarrer les deux services sur ce poste après la préparation, utiliser le profil `analytics`. Compose attend que le contrôle de santé Elasticsearch réussisse avant de démarrer Kibana. Les ports Windows sont réservés à la boucle locale `127.0.0.1`.

```powershell
# Démarrer les deux services Analytics depuis les images préparées.
docker compose --env-file .env.example --profile analytics up -d --no-build --pull never elasticsearch kibana
if ($LASTEXITCODE -ne 0) { throw 'Démarrage des services Analytics en échec.' }
```

## Publication et reprise

Chaque exécution crée un index physique `<alias>-run-<uuid>` isolé. L’identifiant de chaque document est `<symbol>_<date>`, par exemple `A_2017-12-29`. Une erreur HTTP transitoire permet de rejouer le lot avec les mêmes identifiants. Une réponse Bulk partielle provoque le rejeu des seuls documents en erreur transitoire. Les tentatives sont limitées à trois reprises espacées de 1, 2 et 4 secondes. Une erreur permanente, un acquittement incohérent ou un budget épuisé font échouer le traitement.

Après chaque lot, `_mget` relit les documents et compare leur `_source` au JSON envoyé, avec les `null` explicites. Avant publication, le job bloque les écritures sur le candidat, le rafraîchit, vérifie le mapping, les settings et les agrégations, puis déplace l’alias vers ce seul instantané avec une opération atomique. Le champ `is_write_index` réserve une cible unique pour l’alias. Le bloc d’écriture reste appliqué à l’index physique publié. [Multi Get](https://www.elastic.co/guide/en/elasticsearch/reference/8.17/docs-multi-get.html) · [Blocs d’index](https://www.elastic.co/guide/en/elasticsearch/reference/8.17/index-modules-blocks.html) · [Alias](https://www.elastic.co/guide/en/elasticsearch/reference/8.17/aliases.html)

Une relance prépare un nouvel instantané complet. Le lecteur qui interroge l’alias voit une seule génération de données, même si le contenu Gold a changé. Les index précédents et les candidats en échec restent disponibles pour diagnostic ou reprise. Après une réponse de publication incertaine, vérifier la cible de l’alias avant de relancer. Les index accumulés consomment de l’espace disque. Toute décision de suppression est distincte de l’indexation. Les requêtes de lecture et la Data View Kibana utilisent l’alias exact du contexte.

## Tests dans Docker

Les 12 tests ont réussi dans le Spark Master existant. La suite utilise Spark local pour la lecture synthétique et des réponses Elasticsearch simulées pour les opérations HTTP. Elle couvre notamment les identifiants, les `NULL`, les lots, les reprises, les réponses Bulk partielles, la cardinalité et la publication de l’alias.

```powershell
# Préparer un petit dossier de tests dans le Spark Master actif.
$work = '/tmp/financial-indexing-tests-' + [guid]::NewGuid().ToString('N')
docker exec financial-spark-master mkdir $work
if ($LASTEXITCODE -ne 0) { throw 'Répertoire des tests Elasticsearch indisponible.' }
docker cp .\tests\unit\test_index_financial_analytics.py "financial-spark-master:$work/test_index_financial_analytics.py"
if ($LASTEXITCODE -ne 0) { throw 'Copie des tests Elasticsearch en échec.' }

# Exécuter les tests avec Spark local et un système de fichiers local.
$testArgs = @('--master', 'local[1]', '--driver-memory', '768m', '--conf', 'spark.ui.enabled=false', '--conf', 'spark.ui.showConsoleProgress=false', '--conf', 'spark.hadoop.fs.defaultFS=file:///')
docker exec -e PYTHONPATH=/app -e PYTHONDONTWRITEBYTECODE=1 financial-spark-master /opt/spark/bin/spark-submit @testArgs "$work/test_index_financial_analytics.py"
if ($LASTEXITCODE -ne 0) { throw 'Tests Elasticsearch en échec.' }
```

## Indexation réelle après validation

Spark, HDFS et Elasticsearch doivent déjà être actifs. Depuis le conteneur Spark, l’endpoint est `http://elasticsearch:9200`. Les requêtes PowerShell de vérification utilisent le port local `127.0.0.1:9200`.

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

Les six volumes attendus sont, dans l’ordre, le nombre de documents, le nombre de symboles, les documents avec actualités, les documents sans actualité, la somme de `news_count` et les rendements journaliers à `NULL`. La lecture de l’alias a confirmé les volumes de Développement. Le dashboard utilise cet alias. Pour Final ou Démonstration, choisir le contexte correspondant et utiliser ses propres volumes attendus. [Dashboard Kibana](kibana_dashboard.md)

## Requêtes Elasticsearch de vérification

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

Les captures locales `docs/captures/Pipeline ELK Screens/01_elasticsearch_index_publication.png` et `docs/captures/Pipeline ELK Screens/03_elasticsearch_data_validation.png` documentent la publication et les contrôles. Pour la vidéo, montrer la relecture de `A_2017-12-29` par son identifiant déterministe.
