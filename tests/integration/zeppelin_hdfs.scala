{
  // Vérifier que le driver a chargé les XML communs, puis utiliser le FS par défaut.
  val expectedFs = "hdfs://namenode:9000"
  val actualFs = sc.hadoopConfiguration.get("fs.defaultFS")
  require(actualFs == expectedFs, s"Système de fichiers inattendu : $actualFs")

  // Écrire dans un chemin unique pour préserver les résultats et les données métier.
  val path = s"/financial-zeppelin-smoke/parquet-${java.util.UUID.randomUUID()}"
  spark.range(1L, 4L, 1L, 1).write.mode("errorifexists").parquet(path)

  // Relire et vérifier le contenu, au-delà d'un simple test de connexion au NameNode.
  val ids = spark.read.parquet(path).orderBy("id").collect().map(_.getLong(0)).toSeq
  require(ids == Seq(1L, 2L, 3L), s"Valeurs Parquet inattendues : $ids")
  println(s"HDFS $expectedFs$path : ${ids.size} lignes relues (${ids.mkString(", ")}).")
}
