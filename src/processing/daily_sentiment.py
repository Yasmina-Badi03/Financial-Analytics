"""Agréger un lot Silver de prédictions par symbole et séance boursière."""

import argparse
from datetime import datetime, timezone
from time import monotonic
from uuid import uuid4

from pyspark.sql import SparkSession, functions as F

from src.processing.news_to_silver import validate_root
from src.processing.silver_publication import hdfs_path, rename_without_overwrite


KEY = ("symbol", "trading_date", "model_version")
SCORES = {"positive": 1, "neutral": 0, "negative": -1}
INPUT_TYPES = {
    "news_id": "string",
    "symbol": "string",
    "publication_date": "date",
    "trading_date": "date",
    "predicted_sentiment": "string",
    "sentiment_score": "int",
    "confidence": "double",
    "model_version": "string",
}
OUTPUT_TYPES = (
    ("symbol", "string"), ("trading_date", "date"), ("news_count", "bigint"),
    ("positive_count", "bigint"), ("neutral_count", "bigint"), ("negative_count", "bigint"),
    ("avg_sentiment_score", "double"), ("positive_ratio", "double"), ("neutral_ratio", "double"),
    ("negative_ratio", "double"), ("avg_confidence", "double"), ("model_version", "string"),
    ("aggregation_timestamp", "timestamp"), ("year", "int"), ("month", "int"),
)
OUTPUT_COLUMNS = [name for name, _ in OUTPUT_TYPES]
SYMBOL_PATTERN = r"\A[A-Z0-9][A-Z0-9.-]*\z"
TOLERANCE = 1e-12


def invalid_number(column, lower, upper):
    """Détecter les valeurs nulles, non finies ou hors intervalle."""
    return column.isNull() | F.isnan(column) | (column < lower) | (column > upper)


def prepare_predictions(predictions, model_version):
    # Lire uniquement les colonnes nécessaires et valider la version demandée.
    types = dict(predictions.dtypes)
    if any(types.get(name) != dtype for name, dtype in INPUT_TYPES.items()):
        raise ValueError(f"Schéma Silver incompatible : {predictions.dtypes}")
    rows = predictions.select(*INPUT_TYPES)
    version = F.col("model_version")
    selected = version == model_version
    invalid_version = version.isNull() | (F.trim(version) == "") | (version != F.trim(version))
    sentiment = F.col("predicted_sentiment")
    score_by_class = F.create_map(*(F.lit(value) for pair in SCORES.items() for value in pair))
    expected_score = F.element_at(score_by_class, sentiment)
    invalid_prediction = (
        ~F.coalesce(F.col("news_id").rlike(r"\A[0-9a-f]{64}\z"), F.lit(False))
        | ~F.coalesce(F.col("symbol").rlike(SYMBOL_PATTERN), F.lit(False))
        | F.col("publication_date").isNull()
        | (F.col("trading_date").isNotNull() & (F.col("trading_date") < F.col("publication_date")))
        | expected_score.isNull()
        | ~F.col("sentiment_score").eqNullSafe(expected_score)
        | invalid_number(F.col("confidence"), 0.0, 1.0)
    )
    volumes = rows.agg(
        F.count("*").alias("input_count"),
        F.count(F.when(selected, 1)).alias("selected_count"),
        F.count(F.when(invalid_version, 1)).alias("invalid_versions"),
        F.count(F.when(selected & invalid_prediction, 1)).alias("invalid_predictions"),
    ).first()
    if volumes.invalid_versions or volumes.invalid_predictions:
        raise ValueError(
            f"Prédictions Silver invalides : {volumes.invalid_predictions} ligne(s) pour {model_version}, "
            f"{volumes.invalid_versions} version(s) absente(s) ou mal formée(s)."
        )
    if not volumes.selected_count:
        raise ValueError(f"Aucune prédiction pour la version {model_version}.")

    # Retirer les copies identiques, puis refuser les variantes d'une même clé Silver.
    unique = rows.where(selected).distinct()
    dated = F.col("trading_date").isNotNull()
    totals = unique.agg(
        F.count("*").alias("unique_count"),
        F.countDistinct("news_id").alias("distinct_keys"),
        F.count("trading_date").alias("eligible_count"),
        *(F.count(F.when(dated & (sentiment == label), 1)).alias(f"{label}_count") for label in SCORES),
    ).first()
    if totals.unique_count != totals.distinct_keys:
        raise ValueError(f"Prédictions contradictoires pour une même clé (news_id, model_version) : {model_version}.")
    counts = {
        "input_count": volumes.input_count,
        "other_versions": volumes.input_count - volumes.selected_count,
        "duplicates": volumes.selected_count - totals.unique_count,
        "without_session": totals.unique_count - totals.eligible_count,
        "eligible_count": totals.eligible_count,
        **{f"{label}_count": totals[f"{label}_count"] for label in SCORES},
    }
    return unique.where(dated), counts


def aggregate_daily(predictions, timestamp):
    # Calculer les indicateurs par séance à partir des prédictions uniques et datées.
    daily = predictions.groupBy(*KEY).agg(
        F.count("*").alias("news_count"),
        *(F.count(F.when(F.col("predicted_sentiment") == label, 1)).alias(f"{label}_count") for label in SCORES),
        F.avg("sentiment_score").alias("avg_sentiment_score"),
        F.avg("confidence").alias("avg_confidence"),
    )
    for label in SCORES:
        daily = daily.withColumn(f"{label}_ratio", F.col(f"{label}_count") / F.col("news_count"))
    return (
        daily.withColumn("aggregation_timestamp", F.lit(timestamp))
        .withColumn("year", F.year("trading_date"))
        .withColumn("month", F.month("trading_date"))
        .select(*OUTPUT_COLUMNS)
    )


def validate_daily(daily, model_version, expected):
    # Vérifier les types, les champs obligatoires et les identités mathématiques.
    if tuple(daily.dtypes) != OUTPUT_TYPES:
        raise ValueError(f"Schéma Gold incompatible : {daily.dtypes}")
    news_count = F.col("news_count")
    score = F.col("avg_sentiment_score")
    invalid = (
        ~F.coalesce(F.col("symbol").rlike(SYMBOL_PATTERN), F.lit(False))
        | F.col("trading_date").isNull()
        | ~F.col("model_version").eqNullSafe(F.lit(model_version))
        | F.col("aggregation_timestamp").isNull()
        | ~F.col("year").eqNullSafe(F.year("trading_date"))
        | ~F.col("month").eqNullSafe(F.month("trading_date"))
        | news_count.isNull() | (news_count <= 0)
        | invalid_number(score, -1.0, 1.0)
        | invalid_number(F.col("avg_confidence"), 0.0, 1.0)
    )
    # try_divide permet de signaler aussi une ligne corrompue de compteur zéro en mode ANSI.
    class_counts = [F.col(f"{label}_count") for label in SCORES]
    ratios = [F.col(f"{label}_ratio") for label in SCORES]
    invalid = (
        invalid | (sum(class_counts) != news_count) | (F.abs(sum(ratios) - 1.0) > TOLERANCE)
        | (F.abs(score - F.try_divide(F.col("positive_count") - F.col("negative_count"), news_count)) > TOLERANCE)
    )
    for count, ratio in zip(class_counts, ratios):
        invalid = (
            invalid | count.isNull() | (count < 0) | invalid_number(ratio, 0.0, 1.0)
            | (F.abs(ratio - F.try_divide(count, news_count)) > TOLERANCE)
        )

    # Réconcilier chaque classe et le total avec les prédictions retenues.
    summary = daily.agg(
        F.count("*").alias("daily_count"),
        F.countDistinct(*KEY).alias("distinct_keys"),
        F.count(F.when(invalid, 1)).alias("invalid_count"),
        F.sum("news_count").alias("news_count"),
        F.countDistinct("symbol").alias("symbols"),
        F.countDistinct("trading_date").alias("sessions"),
        *(F.sum(f"{label}_count").alias(f"{label}_count") for label in SCORES),
        F.min(score).alias("min_score"), F.max(score).alias("max_score"),
        F.count(F.when(score < 0, 1)).alias("negative_groups"),
        F.count(F.when(score == 0, 1)).alias("zero_groups"),
        F.count(F.when(score > 0, 1)).alias("positive_groups"),
    ).first()
    if summary.invalid_count:
        raise ValueError(f"Agrégats hors contrat : {summary.invalid_count} ligne(s).")
    if summary.daily_count != summary.distinct_keys:
        raise ValueError("Clé Gold (symbol, trading_date, model_version) dupliquée.")
    if (summary.news_count or 0) != expected["eligible_count"] or any(
        (summary[f"{label}_count"] or 0) != expected[f"{label}_count"] for label in SCORES
    ):
        raise ValueError("Cardinalité Gold incohérente avec les prédictions retenues par classe.")
    return summary


def publish_daily(spark, daily, output, model_version, counts):
    # Écrire sur le même système HDFS puis relire avant de promouvoir le dossier.
    target = hdfs_path(spark, output)
    filesystem = target.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if filesystem.exists(target):
        raise FileExistsError(f"Destination Gold déjà présente : {output}")
    gold = output.rsplit("/", 1)[0]
    staging = hdfs_path(spark, f"{gold}/_staging/daily_sentiment/{uuid4().hex}")
    print(f"Staging Gold : {staging}")
    writer = daily.write.mode("errorifexists").option("compression", "snappy")
    if counts["eligible_count"]:
        writer = writer.partitionBy("year", "month")
    writer.parquet(staging.toString())
    stored = spark.read.option("ignoreCorruptFiles", "false").option("ignoreMissingFiles", "false").parquet(staging.toString())
    summary = validate_daily(stored, model_version, counts)

    # Refuser aussi une collision arrivée après le contrôle initial.
    rename_without_overwrite(spark, staging, target)
    return summary


def main():
    # Garder la racine et la version explicites pour toute publication Gold.
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=validate_root)
    parser.add_argument("--model-version", required=True)
    args = parser.parse_args()
    if not args.model_version or args.model_version != args.model_version.strip():
        parser.error("--model-version doit contenir une version sans espaces aux extrémités.")

    input_path = f"{args.root}/silver/sentiment_predictions"
    output = f"{args.root}/gold/daily_sentiment"
    timestamp = datetime.now(timezone.utc)
    started = monotonic()
    spark = (
        SparkSession.builder.appName("Financial Analytics - Daily Sentiment")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "true")
        .getOrCreate()
    )
    try:
        # Comptabiliser toutes les entrées avant de publier le lot de la version choisie.
        predictions = spark.read.option("ignoreCorruptFiles", "false").option("ignoreMissingFiles", "false").parquet(input_path)
        eligible, counts = prepare_predictions(predictions, args.model_version)
        print(f"\nFinancial Analytics | Agrégation journalière des sentiments\nModèle : {args.model_version}")
        print(f"Prédictions lues : {counts['input_count']} | Autres versions : {counts['other_versions']}")
        print(f"Doublons identiques retirés : {counts['duplicates']} | Sans séance : {counts['without_session']}")
        daily = aggregate_daily(eligible, timestamp)
        summary = publish_daily(spark, daily, output, args.model_version, counts)

        # Afficher le bilan contrôlé issu du Parquet publié.
        print(f"Actualités agrégées : {summary.news_count or 0} | Agrégats : {summary.daily_count} | Anomalies : 0")
        print(f"Symboles : {summary.symbols} | Séances : {summary.sessions}")
        print("Classes : " + " | ".join(f"{label}={summary[f'{label}_count'] or 0}" for label in SCORES))
        if summary.daily_count:
            print(f"Actualités par agrégat : {summary.news_count / summary.daily_count:.2f}")
            print(f"Scores moyens min/max : {summary.min_score:.4f} / {summary.max_score:.4f}")
            print(
                f"Répartition des scores moyens : négatifs={summary.negative_groups} "
                f"| nuls={summary.zero_groups} | positifs={summary.positive_groups}"
            )
        print(f"Parquet vérifié et publié : {output} | Durée : {monotonic() - started:.1f} s")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
