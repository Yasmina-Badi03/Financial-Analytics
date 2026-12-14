# Prédiction du sentiment des actualités Silver

`src/ml/predict_sentiment.scala` exécute un lot sur Spark 3.5.1 Standalone. Il recharge le pipeline `finbert_sparkml_v1` depuis HDFS et applique le titre Silver au champ `text`. Les JAR Spark NLP 5.5.3 et leurs dépendances sont fournis par le cache du conteneur Zeppelin existant. Spark distribue les JAR de `--jars` au driver et au Worker. Les trois JAR Scala exclus dans Zeppelin restent fournis par Spark 3.5.1 et Scala 2.12.18. Le pipeline sauvegardé contient ses poids et le classificateur. [Modèle et limites](sentiment_modeling.md) · [Configuration Zeppelin](zeppelin_setup.md#reproduire-la-configuration-finbert) · [Distribution des JAR](https://archive.apache.org/dist/spark/docs/3.5.1/submitting-applications.html#advanced-dependency-management)

La racine complète `hdfs://namenode:9000/datalake/...` sélectionne `pilots/<id>`, `development`, `final` ou `demo`. Le job lit `silver/financial_news` et publie `silver/sentiment_predictions` dans la même racine. Le journal indique le lot, la version du modèle, la cardinalité, les classes et leurs probabilités, les volumes par symbole et source ainsi que le nombre d’actualités sans séance. [Contrat de prédiction](data_contracts.md#4-contrat-des-prédictions-du-sentiment-sentiment-prediction)

Le job s’exécute avec le compte `spark` qui a accès en écriture aux répertoires Silver du pilote et du développement. Il partage `silver/_locks/silver.lock` avec Market et News. Il écrit le lot Snappy dans `silver/_staging/sentiment_predictions/<run_id>/data` et relit le Parquet avant de le publier par renommage atomique. Une destination existante arrête le traitement. Les anomalies de ligne sont isolées dans le staging avec leur motif et bloquent le lot. Une interruption pendant le renommage conserve le verrou. Vérifier l’état du staging, de la destination et du job avant toute reprise. [Publication Silver](silver_setup.md)

## Pilote après validation

Exécuter les blocs dans la même session PowerShell, depuis la racine du projet. Les services Spark et HDFS doivent déjà être actifs. Les commandes utilisent le Spark Master existant en mode client et ne démarrent aucun service. Elles n’interrogent aucun dépôt de dépendances.

### 1. Compiler le traitement et les tests

```powershell
# Préparer un répertoire unique dans le conteneur Spark existant.
$compose = @('compose', '--env-file', '.env.example', '--profile', 'ingestion')
$work = '/tmp/financial-prediction-' + [guid]::NewGuid().ToString('N')
docker @compose exec -T spark-master mkdir $work
if ($LASTEXITCODE -ne 0) { throw 'Répertoire de compilation indisponible.' }

# Copier le test, car le montage /app/src du Master ne contient que le code source.
docker cp .\tests\unit\test_predict_sentiment.scala "financial-spark-master:$work/test_predict_sentiment.scala"
if ($LASTEXITCODE -ne 0) { throw 'Copie des tests en échec.' }

# Utiliser le compilateur Scala fourni par Spark et produire le JAR du projet dans /tmp.
$application = "$work/predict_sentiment.jar"
docker @compose exec -T spark-master java -Xmx768m -cp '/opt/spark/jars/*' scala.tools.nsc.Main -usejavacp -encoding UTF-8 -d $application /app/src/ml/predict_sentiment.scala "$work/test_predict_sentiment.scala"
if ($LASTEXITCODE -ne 0) { throw 'Compilation Scala en échec.' }
```

### 2. Exécuter les tests en mémoire

La suite Scala a réussi sur Spark `local[1]` dans Docker avec un code de sortie 0. Les assertions couvrent les racines, `news_id`, les scores, la confiance et la cardinalité à partir de données synthétiques.

```powershell
# Tester les racines, identifiants, scores, probabilités et écarts de cardinalité sur des données synthétiques.
$test = @('--master', 'local[1]', '--driver-memory', '768m', '--conf', 'spark.ui.enabled=false', '--conf', 'spark.ui.showConsoleProgress=false', '--conf', 'spark.sql.shuffle.partitions=2', '--conf', 'spark.sql.ansi.enabled=true', '--conf', 'spark.hadoop.fs.defaultFS=file:///', '--conf', "spark.sql.warehouse.dir=file:$work/warehouse")
docker @compose exec -T spark-master /opt/spark/bin/spark-submit @test --class TestPredictSentiment $application
if ($LASTEXITCODE -ne 0) { throw 'Tests unitaires de prédiction en échec.' }
```

### 3. Préparer le cache de JAR local au Spark Master

Le cache `/tmp/financial-spark-nlp-5.5.3` du Spark Master a été vérifié après transfert en flux depuis Zeppelin. Il contient **84 JAR, 590 965 212 octets (environ 564 Mio)**, dont `spark-nlp_2.12-5.5.3.jar` et `onnxruntime-1.19.2.jar`. Son empreinte SHA-256 correspond à l’inventaire source. Les trois JAR Scala exclus sont absents.

Le montage d’image Spark fait échouer `docker cp` sur le conteneur Zeppelin arrêté. Le bloc de reprise utilise donc un export Docker en flux, puis extrait uniquement les JAR de `/opt/zeppelin/local-repo/spark/`. La lecture du système de fichiers Zeppelin de 13,44 Go peut prendre plusieurs minutes. Lorsque le cache existe, le bloc vérifie son contenu et prépare `$jars` pour le pilote. [Export Docker](https://docs.docker.com/reference/cli/docker/container/export/)

```powershell
# Transférer une seule fois les JAR existants vers le cache du Master Spark.
$cache = '/tmp/financial-spark-nlp-5.5.3'
docker @compose exec -T spark-master test -d $cache
if ($LASTEXITCODE -eq 1) {
    docker @compose exec -T spark-master mkdir $cache
    if ($LASTEXITCODE -ne 0) { throw 'Création du cache Spark NLP en échec.' }
    cmd.exe /d /c "docker export financial-zeppelin | docker exec -i financial-spark-master tar -xf - -C $cache --strip-components=4 --wildcards opt/zeppelin/local-repo/spark/*.jar"
    if ($LASTEXITCODE -ne 0) { throw 'Transfert interrompu. Vérifier le cache partiel avant de reprendre.' }
} elseif ($LASTEXITCODE -ne 0) {
    throw 'Vérification du cache Spark NLP en échec.'
}

# Vérifier la présence de Spark NLP 5.5.3 et l’absence de bibliothèques Scala concurrentes.
$jars = [string[]]@(docker @compose exec -T spark-master find $cache -maxdepth 1 -type f -name '*.jar')
if ($LASTEXITCODE -ne 0 -or $jars.Count -ne 84 -or $jars -notcontains "$cache/spark-nlp_2.12-5.5.3.jar" -or ($jars -match '/scala-(library|reflect|compiler)-')) {
    throw 'Cache Spark NLP incomplet ou incohérent. Aucune dépendance ne sera résolue en ligne.'
}
[Array]::Sort($jars, [StringComparer]::Ordinal)

# Comparer l’empreinte des 84 JAR à l’inventaire vérifié dans Zeppelin.
$digests = @(docker @compose exec -T spark-master sha256sum @jars)
if ($LASTEXITCODE -ne 0 -or $digests.Count -ne $jars.Count) { throw 'Calcul des empreintes des JAR en échec.' }
$manifest = (($digests | ForEach-Object { $_.Replace("  $cache/", '  ') }) -join "`n") + "`n"
$sha = [System.Security.Cryptography.SHA256]::Create()
try {
    $fingerprint = [BitConverter]::ToString($sha.ComputeHash([Text.Encoding]::UTF8.GetBytes($manifest))).Replace('-', '').ToLowerInvariant()
} finally {
    $sha.Dispose()
}
if ($fingerprint -ne '1a4b938a55ba8a55c144db4540aa23c6f6bd7e62a6b32027e7b7a6c3668fff2e') {
    throw "Les JAR copiés diffèrent de l’inventaire Zeppelin validé."
}
```

Si un transfert est interrompu, choisir un nouveau répertoire dans `/tmp` pour `$cache` et reprendre cette étape. Le cache ou le lot partiel reste disponible pour diagnostic. Un nouveau conteneur Spark Master devra à nouveau recevoir le cache.

### 4. Lancer le pilote sur une actualité

```powershell
# Soumettre le pilote sur le cluster existant avec un cœur et contrôler le volume attendu.
$root = 'hdfs://namenode:9000/datalake/pilots/20261211-205645'
$spark = @('--master', 'spark://spark-master:7077', '--deploy-mode', 'client', '--conf', 'spark.driver.host=spark-master', '--driver-memory', '1g', '--executor-memory', '768m', '--executor-cores', '1', '--total-executor-cores', '1', '--conf', 'spark.sql.shuffle.partitions=4', '--conf', 'spark.ui.showConsoleProgress=false')
docker @compose exec -T spark-master /opt/spark/bin/spark-submit @spark --jars ($jars -join ',') --class PredictSentiment $application $root 1
if ($LASTEXITCODE -ne 0) { throw 'Prédiction du pilote en échec. Consulter le bilan et le staging.' }
```

Le pilote est vérifiable par une actualité lue, une prédiction vérifiée et publiée, zéro échec, une classe autorisée et la destination `hdfs://namenode:9000/datalake/pilots/20261211-205645/silver/sentiment_predictions`. La capture du bilan de ce pilote reste à réaliser.

Le binôme a confirmé en Développement 965 prédictions `finbert_sparkml_v1` avec une séance, dont 864 neutres, 69 positives et 32 négatives. La capture locale `docs/captures/Pipeline Gold Screens/01_top3_predictions_per_sentiment.png` illustre cette sortie. Ces prédictions alimentent l’agrégation journalière. [Traitement Gold](daily_sentiment.md)
