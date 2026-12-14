import java.sql.Timestamp
import java.time.Instant
import java.util.UUID

import org.apache.hadoop.fs.{FileContext, Options, Path}
import org.apache.hadoop.fs.permission.FsAction
import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.storage.StorageLevel

object PredictSentiment {
  // Définir le sous-ensemble Silver conservé et le schéma contractuel de sortie.
  val ModelVersion = "finbert_sparkml_v1"
  private val ModelPath = s"hdfs://namenode:9000/datalake/models/$ModelVersion"
  private val Context = "hdfs://namenode:9000/datalake/(development|final|demo|pilots/[A-Za-z0-9_-][A-Za-z0-9_.-]*)".r
  private val SourceTypes = Seq(
    "symbol" -> StringType, "published_at" -> TimestampType, "publication_date" -> DateType,
    "trading_date" -> DateType, "title" -> StringType, "url" -> StringType, "source" -> StringType
  )
  private val OutputTypes = Seq("news_id" -> StringType) ++ SourceTypes ++ Seq(
    "predicted_sentiment" -> StringType, "sentiment_score" -> IntegerType, "confidence" -> DoubleType,
    "model_version" -> StringType, "prediction_timestamp" -> TimestampType,
    "year" -> IntegerType, "month" -> IntegerType
  )
  private val SourceColumns = SourceTypes.map { case (name, _) => col(name) }
  private val OutputColumns = OutputTypes.map { case (name, _) => col(name) }
  private val Nullable = Set("published_at", "trading_date", "url")

  // Forcer une racine HDFS explicite parmi les quatre contextes du projet.
  def contextRoot(root: String): String = {
    val normalized = root.stripSuffix("/")
    require(Context.pattern.matcher(normalized).matches(), s"Racine HDFS de contexte invalide : $root")
    normalized
  }

  // Reconstituer exactement la clé de déduplication de news_to_silver.py.
  def withNewsId(news: DataFrame): DataFrame = {
    val key = struct(
      col("symbol"),
      when(col("url").isNotNull, lit("url")).otherwise(lit("title_date")).as("kind"),
      col("url"),
      when(col("url").isNull, lower(trim(col("title")))).as("title"),
      when(col("url").isNull, col("publication_date")).as("publication_date")
    )
    val serialized = to_json(key, Map("ignoreNullFields" -> "false", "dateFormat" -> "yyyy-MM-dd"))
    news.withColumn("news_id", sha2(serialized, 256))
  }

  // Lire la probabilité à l'indice prédit et vérifier le décodeur du modèle sauvegardé.
  def withScores(rows: DataFrame): DataFrame = {
    val validIndex = col("prediction").isin(0.0, 1.0, 2.0)
    val index = when(validIndex, col("prediction").cast(IntegerType))
    val probabilities = when(col("probability").isNotNull, vector_to_array(col("probability")))
    val labels = array(lit("negative"), lit("neutral"), lit("positive"))
    val prediction = rows.withColumn("_probabilities", probabilities)
      .withColumn("sentiment_score", when(col("predicted_sentiment") === "negative", -1)
        .when(col("predicted_sentiment") === "neutral", 0)
        .when(col("predicted_sentiment") === "positive", 1))
      .withColumn("confidence", get(col("_probabilities"), index))

    val invalidClass = col("prediction").isNull || !validIndex ||
      !col("predicted_sentiment").eqNullSafe(get(labels, index))
    val invalidConfidence = col("_probabilities").isNull || size(col("_probabilities")) =!= 3 ||
      exists(col("_probabilities"), p => p.isNull || isnan(p) || p < 0.0 || p > 1.0)
    prediction.withColumn("_failure", when(invalidClass, "classe_ou_indice_invalide")
      .when(invalidConfidence, "probabilites_invalides"))
      .drop("_probabilities")
  }

  // Comparer les clés et les valeurs avec leurs multiplicités, y compris les NULL.
  def requireSameRows(expected: DataFrame, actual: DataFrame, description: String): Unit = {
    val differences = expected.exceptAll(actual).unionByName(actual.exceptAll(expected))
    require(differences.isEmpty, s"Cardinalité ou contenu incohérent : $description")
  }

  private def auditSchema(rows: DataFrame, expected: Seq[(String, DataType)]): Unit = {
    val actual = rows.schema.fields.map(field => (field.name, field.dataType)).toSeq
    require(actual == expected, s"Schéma inattendu : ${rows.schema.simpleString}")
  }

  private def missingRequired(names: Seq[String]): Column =
    names.filterNot(Nullable).map(name => col(name).isNull).reduce(_ || _)

  private def rejectWhenPresent(rejected: DataFrame, path: Path): Unit = {
    val count = rejected.count()
    if (count > 0) {
      rejected.write.mode("errorifexists").option("compression", "snappy").parquet(path.toString)
      throw new IllegalArgumentException(s"$count ligne(s) en échec ; détails : $path")
    }
  }

  def run(spark: SparkSession, root: String, expectedCount: Option[Long]): Unit = {
    // Vérifier le cluster, les droits et l'exclusivité avec les jobs Silver.
    require(spark.sparkContext.master == "spark://spark-master:7077", "Cluster Spark Standalone requis")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.sources.partitionColumnTypeInference.enabled", "true")
    val started = Instant.now()
    val silver = new Path(contextRoot(root), "silver")
    val input = new Path(silver, "financial_news")
    val output = new Path(silver, "sentiment_predictions")
    val runId = UUID.randomUUID().toString
    val stage = new Path(silver, s"_staging/sentiment_predictions/$runId")
    val data = new Path(stage, "data")
    val conf = spark.sparkContext.hadoopConfiguration
    val fs = silver.getFileSystem(conf)
    fs.access(silver, FsAction.WRITE_EXECUTE)
    fs.access(new Path(ModelPath), FsAction.READ_EXECUTE)
    val lock = new Path(silver, "_locks/silver.lock")
    require(fs.mkdirs(lock.getParent), s"Impossible de préparer ${lock.getParent}")
    val lockFile = fs.create(lock, false)
    try lockFile.writeBytes(s"$runId $output\n") finally lockFile.close()

    var releaseLock = true
    try {
      require(!fs.exists(output), s"Destination déjà présente : $output")
      val news = spark.read.option("ignoreCorruptFiles", "false").option("ignoreMissingFiles", "false")
        .parquet(input.toString).select(SourceColumns: _*)
      auditSchema(news, SourceTypes)
      val keyed = withNewsId(news)
      val inputCount = keyed.count()
      require(inputCount > 0 && expectedCount.forall(_ == inputCount),
        s"Volume d'entrée inattendu : $inputCount (attendu : ${expectedCount.fold("strictement positif")(_.toString)})")
      println(s"Financial Analytics | Prédiction du sentiment\nContexte : $root\nLot : $runId\nActualités lues : $inputCount")

      // Isoler les entrées incorrectes avant de charger FinBERT.
      val invalid = missingRequired(SourceTypes.map(_._1)) || !col("title").rlike("\\S")
      rejectWhenPresent(keyed.where(invalid).withColumn("_failure", lit("entree_silver_invalide")),
        new Path(stage, "invalid_input"))
      val duplicates = keyed.groupBy("news_id").count().where(col("count") > 1).select("news_id")
      rejectWhenPresent(keyed.join(duplicates, Seq("news_id"), "left_semi")
        .withColumn("_failure", lit("news_id_duplique")), new Path(stage, "duplicate_input"))

      // Garder en cache les résultats projetés pour les contrôles et l'écriture.
      val pipeline = PipelineModel.load(ModelPath)
      val scored = withScores(pipeline.transform(keyed.withColumn("text", col("title"))))
        .withColumn("model_version", lit(ModelVersion))
        .withColumn("prediction_timestamp", lit(Timestamp.from(started)))
        .withColumn("year", year(col("publication_date")))
        .withColumn("month", month(col("publication_date")))
        .select((OutputColumns :+ col("_failure")): _*)
        .persist(StorageLevel.MEMORY_AND_DISK)

      try {
        val rejected = scored.where(col("_failure").isNotNull)
        rejectWhenPresent(rejected, new Path(stage, "invalid_prediction"))
        val predictions = scored.drop("_failure")
        val matched = col("news_id") +: SourceColumns
        requireSameRows(keyed.select(matched: _*), predictions.select(matched: _*), "entrées et prédictions")

        // Relire le Parquet et valider le contrat avant la publication atomique.
        predictions.write.mode("errorifexists").option("compression", "snappy")
          .partitionBy("year", "month").parquet(data.toString)
        val stored = spark.read.option("ignoreCorruptFiles", "false").option("ignoreMissingFiles", "false")
          .parquet(data.toString)
        auditSchema(stored, OutputTypes)
        val badOutput = missingRequired(OutputTypes.map(_._1)) ||
          col("year") =!= year(col("publication_date")) || col("month") =!= month(col("publication_date"))
        require(stored.where(badOutput).isEmpty, "Champs obligatoires ou partitions invalides en Parquet")
        requireSameRows(predictions, stored, "prédictions et Parquet relu")
        // Afficher le bilan à partir du Parquet relu avant de rendre le lot visible.
        println(s"Modèle : $ModelVersion | Prédictions vérifiées : $inputCount | Échecs : 0")
        println(s"Sans séance : ${stored.where(col("trading_date").isNull).count()}")
        stored.groupBy("predicted_sentiment").agg(count("*").as("actualites"),
          min("confidence").as("confiance_min"), avg("confidence").as("confiance_moyenne"),
          max("confidence").as("confiance_max")).orderBy("predicted_sentiment").show()
        stored.groupBy("symbol", "source").count().orderBy("symbol", "source").show()

        // Conserver le verrou si le résultat du renommage reste incertain.
        require(!fs.exists(output), s"Destination apparue pendant le traitement : $output")
        releaseLock = false
        FileContext.getFileContext(output.toUri, conf).rename(data, output, Options.Rename.NONE)
        releaseLock = true
      } finally scored.unpersist()

      println(s"Prédictions publiées : $inputCount | Durée : ${java.time.Duration.between(started, Instant.now()).toSeconds} s")
      println(s"Parquet vérifié et publié : $output")
    } finally {
      if (releaseLock) require(fs.delete(lock, false), s"Impossible de libérer $lock")
      else System.err.println(s"Publication à contrôler ; verrou conservé : $lock ; staging : $stage")
    }
  }

  // Lancer une application Spark finie et propager les erreurs à spark-submit.
  def main(args: Array[String]): Unit = {
    require(args.length == 1 || args.length == 2, "Usage : PredictSentiment <racine HDFS> [volume attendu]")
    val root = contextRoot(args(0))
    val expected = args.lift(1).map(_.toLong)
    require(expected.forall(_ > 0), "Le volume attendu doit être positif")
    val spark = SparkSession.builder().appName("Financial Analytics - Sentiment Prediction").getOrCreate()
    try run(spark, root, expected) finally spark.stop()
  }
}
