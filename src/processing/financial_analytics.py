"""Enrichir les prix Silver par les agrégats journaliers du sentiment Gold."""

import argparse
from datetime import datetime, timezone
from time import monotonic
from uuid import uuid4

from pyspark.sql import SparkSession, Window, functions as F

from src.processing import daily_sentiment
from src.processing.market_to_silver import MAX_FINITE, SILVER_TYPES, finite_positive, get_nyse_calendar, validate_root
from src.processing.silver_publication import hdfs_path, rename_without_overwrite


KEY = ("symbol", "date")
CLASSES = tuple(daily_sentiment.SCORES)
COUNTERS = ["news_count", *(f"{label}_count" for label in CLASSES)]
SENTIMENT_VALUES = ["avg_sentiment_score", *(f"{label}_ratio" for label in CLASSES), "avg_confidence"]
MARKET_TYPES = {name: dtype for name, dtype in SILVER_TYPES if name not in {"ingestion_timestamp", "year", "month"}}
MARKET_FIELDS = (*KEY, "open", "high", "low", "close", "adjusted_close", "volume", "market_source")
OUTPUT_TYPES = (
    ("symbol", "string"), ("date", "date"), ("open", "double"), ("high", "double"),
    ("low", "double"), ("close", "double"), ("adjusted_close", "double"), ("volume", "bigint"),
    ("previous_close", "double"), ("daily_return_pct", "double"), ("intraday_return_pct", "double"),
    ("price_range", "double"), ("market_direction", "string"),
    *((name, "bigint") for name in COUNTERS), *((name, "double") for name in SENTIMENT_VALUES),
    ("has_news", "boolean"), ("market_source", "string"), ("model_version", "string"),
    ("processing_timestamp", "timestamp"), ("year", "int"), ("month", "int"),
)
NULLABLE = {"adjusted_close", "previous_close", "daily_return_pct", "market_direction", *SENTIMENT_VALUES}


def prepare_market(rows):
    # Vérifier la projection OHLCV et l'unicité avant de créer la fenêtre LAG.
    types = dict(rows.dtypes)
    if any(types.get(name) != dtype for name, dtype in MARKET_TYPES.items()):
        raise ValueError(f"Schéma Silver Market incompatible : {rows.dtypes}")
    market = rows.select(*MARKET_TYPES).withColumnRenamed("source", "market_source")
    invalid = (
        ~F.coalesce(F.col("symbol").rlike(daily_sentiment.SYMBOL_PATTERN), F.lit(False))
        | F.col("date").isNull() | F.col("volume").isNull() | (F.col("volume") < 0)
        | F.col("market_source").isNull() | (F.trim(F.col("market_source")) == "")
        | ~finite_positive(F.col("open")) | ~finite_positive(F.col("high"))
        | ~finite_positive(F.col("low")) | ~finite_positive(F.col("close"))
        | (F.col("low") > F.least("open", "close")) | (F.col("high") < F.greatest("open", "close"))
        | (F.col("adjusted_close").isNotNull() & ~finite_positive(F.col("adjusted_close")))
    )
    stats = market.agg(
        F.count("*").alias("market_count"), F.countDistinct(*KEY).alias("distinct_keys"),
        F.count(F.when(invalid, 1)).alias("invalid_count"),
        F.min("date").alias("first_date"), F.max("date").alias("last_date"),
    ).first()
    if stats.invalid_count or not stats.market_count:
        raise ValueError(f"Silver Market vide ou invalide : {stats.invalid_count} ligne(s) hors contrat.")
    if stats.market_count != stats.distinct_keys:
        raise ValueError("Clé Silver Market (symbol, date) dupliquée.")
    return market, stats


def percent_change(current, base):
    """Exprimer une variation en pourcentage avec une division sûre en mode ANSI."""
    return F.try_divide(current - base, base) * 100.0


def market_direction(daily_return):
    """Distinguer hausse, baisse, stabilité et absence de rendement."""
    return F.when(daily_return > 0, "up").when(daily_return < 0, "down").when(daily_return == 0, "stable")


def add_financial_indicators(market, bounds):
    # Construire une seule relation de dates NYSE et la diffuser à toutes les entreprises.
    schedule = get_nyse_calendar().schedule(start_date=str(bounds.first_date), end_date=str(bounds.last_date))
    sessions = [session.date() for session in schedule.index]
    calendar = market.sparkSession.createDataFrame(
        list(zip(sessions, [None] + sessions[:-1])), "date date, _expected_previous_date date"
    )
    if not market.select("date").join(F.broadcast(calendar.select("date")), "date", "left_anti").isEmpty():
        raise ValueError("Silver Market contient une date hors séance NYSE.")

    # Comparer la ligne précédente du symbole à la séance précédente du calendrier.
    window = Window.partitionBy("symbol").orderBy("date")
    lagged = (
        market.withColumn("_lagged_date", F.lag("date").over(window))
        .withColumn("_lagged_close", F.lag("close").over(window))
        .withColumn("_lagged_source", F.lag("market_source").over(window))
        .join(F.broadcast(calendar), "date")
    )
    consecutive = F.col("_lagged_date") == F.col("_expected_previous_date")
    same_source = F.col("market_source") == F.col("_lagged_source")
    return (
        lagged.withColumn("previous_close", F.when(consecutive, F.col("_lagged_close")))
        .withColumn("daily_return_pct", F.when(same_source, percent_change(F.col("close"), F.col("previous_close"))))
        .withColumn("intraday_return_pct", percent_change(F.col("close"), F.col("open")))
        .withColumn("price_range", F.col("high") - F.col("low"))
        .withColumn("market_direction", market_direction(F.col("daily_return_pct")))
        .drop("_lagged_date", "_lagged_close", "_lagged_source", "_expected_previous_date")
    )


def prepare_sentiment(rows, model_version):
    # Vérifier le contrat journalier existant pour la seule version demandée.
    if tuple(rows.dtypes) != daily_sentiment.OUTPUT_TYPES:
        raise ValueError(f"Schéma Gold daily_sentiment incompatible : {rows.dtypes}")
    selected = rows.where(F.col("model_version") == model_version)
    sums = selected.agg(*(F.sum(name).alias(name) for name in COUNTERS)).first()
    expected = {name: sums[name] or 0 for name in COUNTERS[1:]}
    expected["eligible_count"] = sums.news_count or 0
    stats = daily_sentiment.validate_daily(selected, model_version, expected)
    if not stats.daily_count and not rows.isEmpty():
        raise ValueError(f"Aucun agrégat pour la version {model_version}.")
    return selected.select("symbol", F.col("trading_date").alias("date"), *COUNTERS, *SENTIMENT_VALUES), stats


def check_coverage(market, sentiment, market_stats, sentiment_stats, expected_counts=None):
    # Détecter les agrégats qui seraient perdus lors de la jointure gauche.
    orphans = sentiment.join(market.select(*KEY), list(KEY), "left_anti").agg(
        F.count("*").alias("aggregate_count"), F.sum("news_count").alias("news_count")
    ).first()
    if orphans.aggregate_count:
        raise ValueError(f"Sans prix correspondant : {orphans.aggregate_count} agrégat(s), {orphans.news_count} actualité(s).")
    counts = (market_stats.market_count, sentiment_stats.daily_count, sentiment_stats.news_count or 0)
    if expected_counts is not None and counts != tuple(expected_counts):
        raise ValueError(f"Volumes inattendus (prix, agrégats, actualités) : {counts}, attendus {tuple(expected_counts)}.")
    return counts


def enrich_market(indicators, sentiment, model_version, timestamp):
    # Conserver tout le marché, puis remplir uniquement les quatre compteurs manquants.
    return (
        indicators.join(sentiment, list(KEY), "left")
        .withColumn("has_news", F.col("news_count").isNotNull())
        .fillna(0, subset=COUNTERS)
        .withColumn("model_version", F.lit(model_version))
        .withColumn("processing_timestamp", F.lit(timestamp))
        .withColumn("year", F.year("date"))
        .withColumn("month", F.month("date"))
        .select(*(name for name, _ in OUTPUT_TYPES))
    )


def validate_analytics(stored, market, sentiment, model_version, expected):
    # Contrôler le schéma, les formules et la distinction entre zéro et NULL.
    if tuple(stored.dtypes) != OUTPUT_TYPES:
        raise ValueError(f"Schéma Gold financial_analytics incompatible : {stored.dtypes}")
    required_null = F.lit(False)
    for name, _ in OUTPUT_TYPES:
        if name not in NULLABLE:
            required_null = required_null | F.col(name).isNull()
    has_news = F.col("has_news")
    score = F.col("avg_sentiment_score")
    previous = F.col("previous_close")
    daily_return = F.col("daily_return_pct")
    invalid = (
        required_null | ~F.col("model_version").eqNullSafe(F.lit(model_version))
        | ~F.col("year").eqNullSafe(F.year("date")) | ~F.col("month").eqNullSafe(F.month("date"))
        | ~has_news.eqNullSafe(F.col("news_count") > 0)
        | (has_news & daily_sentiment.invalid_number(score, -1.0, 1.0))
        | (previous.isNotNull() & ~finite_positive(previous))
        | ~F.col("intraday_return_pct").eqNullSafe(percent_change(F.col("close"), F.col("open")))
        | daily_sentiment.invalid_number(F.col("intraday_return_pct"), -MAX_FINITE, MAX_FINITE)
        | ~F.col("price_range").eqNullSafe(F.col("high") - F.col("low"))
        | (daily_return.isNotNull() & (
            daily_sentiment.invalid_number(daily_return, -MAX_FINITE, MAX_FINITE)
            | ~daily_return.eqNullSafe(percent_change(F.col("close"), previous))
        ))
        | ~F.col("market_direction").eqNullSafe(market_direction(daily_return))
    )
    for name in COUNTERS:
        invalid = invalid | (~has_news & (F.col(name) != 0))
    for name in SENTIMENT_VALUES:
        invalid = invalid | (~has_news & F.col(name).isNotNull())

    # Réconcilier les clés, les prix et les agrégats avec les deux sources.
    stats = stored.agg(
        F.count("*").alias("market_count"), F.countDistinct(*KEY).alias("distinct_keys"),
        F.countDistinct("symbol").alias("symbols"), F.count(F.when(has_news, 1)).alias("with_news"),
        F.sum("news_count").alias("news_count"), F.count(F.when(invalid, 1)).alias("invalid_count"),
        F.count(F.when(previous.isNull(), 1)).alias("missing_previous_close"),
        F.count(F.when(daily_return.isNull(), 1)).alias("missing_return"),
    ).first()
    if stats.invalid_count:
        raise ValueError(f"Gold financial_analytics hors contrat : {stats.invalid_count} ligne(s).")
    if stats.market_count != stats.distinct_keys:
        raise ValueError("Clé Gold financial_analytics (symbol, date) dupliquée.")
    if (stats.market_count, stats.with_news, stats.news_count or 0) != expected:
        raise ValueError("Cardinalité Gold incohérente avec Silver Market et les agrégats associés.")
    if not market.select(*MARKET_FIELDS).exceptAll(stored.select(*MARKET_FIELDS)).isEmpty():
        raise ValueError("Des clés ou valeurs de Silver Market ont été perdues ou modifiées.")
    fields = [*KEY, *COUNTERS, *SENTIMENT_VALUES]
    if not sentiment.select(*fields).exceptAll(stored.where(has_news).select(*fields)).isEmpty():
        raise ValueError("Des valeurs de sentiment ont été perdues ou modifiées.")
    return stats


def publish_analytics(spark, enriched, output, market, sentiment, model_version, expected):
    # Relire le staging Snappy, puis le renommer atomiquement vers la destination exacte.
    target = hdfs_path(spark, output)
    filesystem = target.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    if filesystem.exists(target):
        raise FileExistsError(f"Destination Gold déjà présente : {output}")
    gold = output.rsplit("/", 1)[0]
    staging = hdfs_path(spark, f"{gold}/_staging/financial_analytics/{uuid4().hex}")
    print(f"Staging Gold : {staging}")
    enriched.write.mode("errorifexists").option("compression", "snappy").partitionBy("year", "month").parquet(staging.toString())
    stored = spark.read.option("ignoreCorruptFiles", "false").option("ignoreMissingFiles", "false").parquet(staging.toString())
    stats = validate_analytics(stored, market, sentiment, model_version, expected)
    rename_without_overwrite(spark, staging, target)
    return stats


def main():
    # Rendre la racine, le modèle et les volumes de référence explicites.
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=validate_root, required=True)
    parser.add_argument("--model-version", required=True)
    parser.add_argument("--expected-counts", nargs=3, type=int, metavar=("PRIX", "AGREGATS", "ACTUALITES"))
    args = parser.parse_args()
    if not args.model_version or args.model_version != args.model_version.strip():
        parser.error("--model-version doit contenir une version sans espaces aux extrémités.")
    if args.expected_counts is not None and any(count < 0 for count in args.expected_counts):
        parser.error("Les volumes attendus doivent être positifs ou nuls.")

    timestamp = datetime.now(timezone.utc)
    started = monotonic()
    spark = (
        SparkSession.builder.appName("Financial Analytics - Financial Analytics Gold")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "true")
        .getOrCreate()
    )
    try:
        # Valider les deux sources du même contexte avant le calcul et la publication.
        reader = spark.read.option("ignoreCorruptFiles", "false").option("ignoreMissingFiles", "false")
        market, market_stats = prepare_market(reader.parquet(f"{args.root}/silver/market_data"))
        sentiment, sentiment_stats = prepare_sentiment(reader.parquet(f"{args.root}/gold/daily_sentiment"), args.model_version)
        expected = check_coverage(market, sentiment, market_stats, sentiment_stats, args.expected_counts)
        enriched = enrich_market(add_financial_indicators(market, market_stats), sentiment, args.model_version, timestamp)
        path = f"{args.root}/gold/financial_analytics"
        stats = publish_analytics(spark, enriched, path, market, sentiment, args.model_version, expected)

        # Afficher le bilan mesuré sur les lignes relues et validées.
        print(f"\nFinancial Analytics | Gold — enregistrements enrichis\nVersion : {args.model_version}")
        print(f"Prix lus : {expected[0]} | Lignes Gold : {stats.market_count} | Symboles : {stats.symbols}")
        print(f"Séances avec actualités : {stats.with_news} | Sans actualité : {stats.market_count - stats.with_news}")
        print(f"Agrégats associés : {stats.with_news}/{expected[1]} | Actualités conservées : {stats.news_count or 0}")
        print(f"Première date : {market_stats.first_date} | Dernière date : {market_stats.last_date}")
        print(f"Sans clôture précédente : {stats.missing_previous_close} | Sans rendement : {stats.missing_return}")
        print(f"Parquet vérifié et publié : {path} | Durée : {monotonic() - started:.1f} s")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
