{
  // Vérifier la distribution et le cluster utilisés par l'interpréteur Scala.
  require(sc.version == "3.5.1", s"Version Spark inattendue : ${sc.version}")
  require(sc.master == "spark://spark-master:7077", s"Master inattendu : ${sc.master}")
  val scalaVersion = scala.util.Properties.versionNumberString
  require(scalaVersion.startsWith("2.12."), s"Version Scala inattendue : $scalaVersion")
  val sparkConf = sc.getConf
  require(sparkConf.get("spark.driver.memory") == "1g")
  require(sparkConf.get("spark.executor.memory") == "768m")
  require(sparkConf.get("spark.cores.max") == "1")

  // Relever l'identifiant d'exécuteur depuis une tâche, puis contrôler le résultat.
  val result = sc.parallelize(Seq(1, 2, 3), 1).mapPartitions { values =>
    Iterator.single((org.apache.spark.SparkEnv.get.executorId, values.sum))
  }.collect()
  require(result.length == 1 && result.head._2 == 6, "Somme distribuée inattendue.")
  val executorId = result.head._1
  require(executorId != "driver", "La tâche doit s'exécuter sur le Worker Spark.")

  // Charger un estimateur Spark ML sans entraîner de modèle ni lire de dataset.
  val estimator = new org.apache.spark.ml.classification.LogisticRegression()
  val hdfsUser = org.apache.hadoop.security.UserGroupInformation.getCurrentUser.getShortUserName
  println(s"Spark ${sc.version}, Scala $scalaVersion, master ${sc.master}")
  println(s"Exécuteur $executorId, somme 6, Spark ML chargé (${estimator.uid}), utilisateur HDFS $hdfsUser")
}
