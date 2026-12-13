"""Verrouiller et publier les sorties Silver sur le système de fichiers HDFS."""

from contextlib import contextmanager

from pyspark.sql import functions as F


OUTPUTS = ("silver", "rejected", "quality")


class RecoveryRequired(RuntimeError):
    """Signaler une restauration incomplète qui impose de conserver le verrou."""


def hdfs_filesystem(spark):
    # Reprendre la configuration Hadoop de la session Spark.
    return spark._jvm.org.apache.hadoop.fs.FileSystem.get(spark._jsc.hadoopConfiguration())


def hdfs_path(spark, path):
    return spark._jvm.org.apache.hadoop.fs.Path(path)


def silver_directory(paths):
    return paths["silver"].rsplit("/", 1)[0]


@contextmanager
def lock_context(spark, paths, run_id):
    # La création exclusive sérialise les jobs Market et News du même contexte.
    fs = hdfs_filesystem(spark)
    directory = f"{silver_directory(paths)}/_locks"
    if not fs.mkdirs(hdfs_path(spark, directory)):
        raise RuntimeError(f"Création impossible : {directory}")
    lock = hdfs_path(spark, f"{directory}/silver.lock")
    try:
        stream = fs.create(lock, False)
    except Exception as error:
        if fs.exists(lock):
            raise FileExistsError(f"Contexte Silver verrouillé : {lock}. Vérifier le run en cours.") from error
        raise
    try:
        stream.writeBytes(f"{run_id} {paths['silver']}\n")
    finally:
        stream.close()

    # Garder la trace d'un arrêt brutal ou d'une restauration incomplète.
    release = True
    try:
        yield
    except RecoveryRequired:
        release = False
        raise
    finally:
        if release and not fs.delete(lock, False):
            raise RecoveryRequired(f"Impossible de libérer le verrou {lock}.")


def assert_outputs_available(spark, paths, overwrite):
    # Refuser le remplacement d'une sortie, y compris des rejets ou du bilan.
    fs = hdfs_filesystem(spark)
    existing = [paths[name] for name in OUTPUTS if fs.exists(hdfs_path(spark, paths[name]))]
    if existing and not overwrite:
        raise FileExistsError("Sorties Silver existantes, remplacement à confirmer : " + ", ".join(existing))


def prepare_staging_directories(spark, paths, run_id):
    # Préparer les parents de destination et isoler les fichiers de cette exécution.
    fs = hdfs_filesystem(spark)
    table = paths["silver"].rsplit("/", 1)[1]
    stage = f"{silver_directory(paths)}/_staging/{table}/{run_id}"
    for parent in (paths["rejected"].rsplit("/", 1)[0], paths["quality"].rsplit("/", 1)[0], stage):
        if not fs.mkdirs(hdfs_path(spark, parent)):
            raise RuntimeError(f"Création impossible : {parent}")
    return {name: f"{stage}/{name}" for name in OUTPUTS}


def write_silver(silver, path):
    # Préserver un Parquet lisible et typé même si toutes les lignes sont rejetées.
    writer = silver.write.mode("errorifexists").option("compression", "snappy")
    if not silver.isEmpty():
        writer = writer.partitionBy("year", "month")
    writer.parquet(path)


def validate_silver_schema(silver, expected_types, required_columns, partition_date):
    # Vérifier les types et la présence des champs métier après relecture.
    if tuple(silver.dtypes) != expected_types:
        raise AssertionError(f"Schéma Silver inattendu : {silver.dtypes}")
    missing = F.lit(False)
    for name in required_columns:
        missing = missing | F.col(name).isNull()
    if silver.where(missing).take(1):
        raise AssertionError("Une colonne Silver obligatoire contient une valeur nulle.")
    wrong_partition = (
        (F.col("year") != F.year(partition_date)) | (F.col("month") != F.month(partition_date))
    )
    if silver.where(wrong_partition).take(1):
        raise AssertionError(f"Partition Silver incohérente avec {partition_date}.")


def rename_without_overwrite(spark, source, destination):
    # FileContext vise le chemin exact et échoue si ce chemin existe déjà.
    jvm = spark._jvm
    options = spark.sparkContext._gateway.new_array(jvm.org.apache.hadoop.fs.Options.Rename, 1)
    options[0] = jvm.org.apache.hadoop.fs.Options.Rename.NONE
    context = jvm.org.apache.hadoop.fs.FileContext.getFileContext(
        destination.toUri(), spark._jsc.hadoopConfiguration()
    )
    context.rename(source, destination, options)


def publish_outputs(spark, paths, staged, run_id, overwrite):
    # Préparer les chemins avant de déplacer la moindre sortie visible.
    assert_outputs_available(spark, paths, overwrite)
    fs = hdfs_filesystem(spark)
    table = paths["silver"].rsplit("/", 1)[1]
    base = silver_directory(paths)
    backup_dir = f"{base}/_backup/{table}/{run_id}"
    failed_dir = f"{base}/_failed/{table}/{run_id}"
    final = {name: hdfs_path(spark, paths[name]) for name in OUTPUTS}
    staging = {name: hdfs_path(spark, staged[name]) for name in OUTPUTS}
    backups = {name: hdfs_path(spark, f"{backup_dir}/{name}") for name in OUTPUTS}
    original = {name for name in OUTPUTS if fs.exists(final[name])}
    if not overwrite and original:
        raise FileExistsError("Une sortie Silver est apparue avant la publication.")
    if not all(fs.exists(path) for path in staging.values()):
        raise FileNotFoundError(f"Staging incomplet pour {table}, run {run_id}.")
    if original and not fs.mkdirs(hdfs_path(spark, backup_dir)):
        raise RuntimeError(f"Création impossible : {backup_dir}")

    # Les anciens résultats restent en sauvegarde lors d'un remplacement explicite.
    try:
        for name in OUTPUTS:
            if name in original:
                rename_without_overwrite(spark, final[name], backups[name])
        for name in OUTPUTS:
            rename_without_overwrite(spark, staging[name], final[name])
    except BaseException:
        # Examiner les chemins réels, y compris si une réponse RPC a été perdue.
        errors = []
        for name in reversed(OUTPUTS):
            try:
                backed_up = fs.exists(backups[name])
                if not fs.exists(staging[name]):
                    if not fs.exists(final[name]) or (name in original and not backed_up):
                        raise RuntimeError(f"État de publication ambigu : {final[name]}")
                    if not fs.mkdirs(hdfs_path(spark, failed_dir)):
                        raise RuntimeError(f"Création impossible : {failed_dir}")
                    rename_without_overwrite(spark, final[name], hdfs_path(spark, f"{failed_dir}/{name}"))
                if backed_up:
                    rename_without_overwrite(spark, backups[name], final[name])
                if fs.exists(final[name]) != (name in original):
                    raise RuntimeError(f"Destination inattendue après restauration : {final[name]}")
            except BaseException as error:
                errors.append(error)
        if errors:
            raise RecoveryRequired(f"Restauration Silver incomplète pour {table}, run {run_id}.") from errors[0]
        raise
