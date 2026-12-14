import org.apache.spark.ml.linalg.{Vector, Vectors}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object TestPredictSentiment {
  def main(args: Array[String]): Unit = {
    // Utiliser exclusivement des jeux synthétiques dans une session Spark locale.
    val spark = SparkSession.builder().appName("Tests de prédiction du sentiment").getOrCreate()
    try test(spark) finally spark.stop()
  }

  private def test(spark: SparkSession): Unit = {
    import spark.implicits._

    // Vérifier les quatre racines et refuser les chemins hors contrat.
    val base = "hdfs://namenode:9000/datalake"
    Seq("development", "final", "demo", "pilots/20261211-205645").foreach { path =>
      val root = s"$base/$path"
      assert(PredictSentiment.contextRoot(root + "/") == root)
    }
    Seq(base, s"$base/pilots/..", s"$base/development/../final", "file:///datalake/demo").foreach { root =>
      assert(scala.util.Try(PredictSentiment.contextRoot(root)).isFailure)
    }

    // Vérifier la stabilité et la séparation des deux formes de clé Silver.
    val news = Seq(
      (1, "A", "https://example.org", "Title One", "2018-01-03"),
      (2, "A", "https://example.org", "Title Two", "2018-01-04"),
      (3, "B", "https://example.org", "Title One", "2018-01-03"),
      (4, "A", null, "  Caf\u00e9 rose  ", "2018-01-03"),
      (5, "A", null, "CAF\u00c9 ROSE", "2018-01-03"),
      (6, "A", null, "Caf\u00e9 rose", "2018-01-04"),
      (7, "A", "https://example.org/x", "Caf\u00e9 rose", "2018-01-03")
    ).toDF("row", "symbol", "url", "title", "publication_date")
      .withColumn("publication_date", to_date(col("publication_date")))
    val keyed = PredictSentiment.withNewsId(news)
    val ids = keyed.select($"row", $"news_id").as[(Int, String)].collect().toMap
    assert(ids(1) == "41d58e35eeb46947a399ec83bb5ac3ea4027e467b09d1d677d2032b276961239")
    assert(ids(4) == "35993acf45837ef748efff33cf25ec110f3dc22d8db3a948312f4244cb04921a")
    assert(ids(1) == ids(2) && ids(4) == ids(5))
    assert(Seq(1, 3, 4, 6, 7).map(ids).distinct.size == 5)
    assert(ids.values.forall(_.matches("[a-f0-9]{64}")))
    assert(keyed.where($"row" === 4).select($"title").as[String].head() == "  Caf\u00e9 rose  ")
    PredictSentiment.requireSameRows(keyed, PredictSentiment.withNewsId(news.repartition(2)), "identifiants stables")

    // Contrôler les trois scores et l'indice de confiance, y compris les bornes.
    val valid = Seq(
      ("negative", 0.0, Vectors.dense(1.0, 0.0, 0.0)),
      ("neutral", 1.0, Vectors.dense(0.2, 0.6, 0.2)),
      ("positive", 2.0, Vectors.dense(0.7, 0.3, 0.0))
    ).toDF("predicted_sentiment", "prediction", "probability")
    val scored = PredictSentiment.withScores(valid)
    val results = scored.select("predicted_sentiment", "sentiment_score", "confidence")
      .as[(String, Int, Double)].collect().toSeq.sortBy(_._2)
    assert(results == Seq(("negative", -1, 1.0), ("neutral", 0, 0.6), ("positive", 1, 0.0)))
    assert(scored.where(col("_failure").isNotNull).isEmpty)

    // Signaler les sorties incohérentes au lieu de les publier.
    val probabilities = Vectors.dense(0.3, 0.4, 0.3)
    val invalid = Seq[(String, Double, Vector)](
      ("neutral", 0.0, probabilities), ("unknown", 1.0, probabilities), (null, 1.0, probabilities),
      ("neutral", -1.0, probabilities), ("neutral", 1.5, probabilities),
      ("neutral", Double.PositiveInfinity, probabilities), ("neutral", 1.0, null),
      ("neutral", 1.0, Vectors.dense(0.6, 0.4)), ("neutral", 1.0, Vectors.dense(0.1, Double.NaN, 0.9)),
      ("neutral", 1.0, Vectors.dense(Double.PositiveInfinity, 0.4, 0.3)),
      ("neutral", 1.0, Vectors.dense(0.0, 1.1, 0.0)), ("neutral", 1.0, Vectors.dense(0.6, -0.1, 0.5))
    ).toDF("predicted_sentiment", "prediction", "probability")
    assert(PredictSentiment.withScores(invalid).where(col("_failure").isNotNull).count() == 12)

    // Détecter une perte, un ajout, un doublon de compensation ou une valeur modifiée.
    val expected = Seq(("a", "title"), ("b", null)).toDF("news_id", "title")
    val scenarios = Seq(
      Seq(("a", "title")), Seq(("a", "title"), ("a", "title")),
      Seq(("a", "title"), ("b", null), ("c", "other")), Seq(("a", "changed"), ("b", null))
    )
    PredictSentiment.requireSameRows(expected, expected.orderBy(desc("news_id")), "données réordonnées")
    scenarios.foreach { rows =>
      val actual = rows.toDF("news_id", "title")
      assert(scala.util.Try(PredictSentiment.requireSameRows(expected, actual, "écart injecté")).isFailure)
    }
    println("Tests de contextes, identifiants, scores, confiance et cardinalité réussis.")
  }
}
