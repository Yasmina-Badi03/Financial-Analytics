"""Construire Silver News a partir de Bronze Financial News.

Le traitement est batch. Les champs techniques restent dans les rejets et
Silver ne contient que le contrat metier, plus les colonnes de partition.
"""

from __future__ import annotations

import argparse
import re
import uuid
from bisect import bisect_left
from datetime import datetime, timedelta, timezone
from typing import Dict, Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.processing.silver_publication import (
    assert_outputs_available,
    lock_context,
    prepare_staging_directories,
    publish_outputs,
    validate_silver_schema,
    write_silver,
    hdfs_filesystem,
    hdfs_path,
)


ROOT_PATTERN = re.compile(
    r"^hdfs://namenode:9000/datalake/"
    r"(?:development|final|demo|pilots/[A-Za-z0-9_-][A-Za-z0-9_.-]*)$"
)
DATE_PATTERN = r"^\d{4}-\d{2}-\d{2}$"
CONVENTIONAL_MIDNIGHT = r"^\d{4}-\d{2}-\d{2}[ T]00:00:00(?:\.0{1,6})?(?: UTC|Z|\+00:00)?$"
ZONED_TIMESTAMP = (
    r"^\d{4}-\d{2}-\d{2}[ T](?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d"
    r"(?:\.\d{1,6})?(?: UTC|Z|[+-]\d{2}:\d{2})$"
)
MARKET_TIME_ZONE = "America/New_York"

SILVER_TYPES = (
    ("symbol", "string"), ("published_at", "timestamp"), ("publication_date", "date"),
    ("trading_date", "date"), ("title", "string"), ("url", "string"), ("publisher", "string"),
    ("article", "string"), ("summary", "string"), ("source", "string"),
    ("ingestion_timestamp", "timestamp"), ("year", "int"), ("month", "int"),
)
SILVER_COLUMNS = tuple(name for name, _ in SILVER_TYPES)

REJECT_COLUMNS = [
    "topic", "partition", "offset", "kafka_key", "kafka_value", "kafka_timestamp",
    "raw_payload", "raw_payload_extracted", "source", "source_file", "source_line",
    "source_uri", "source_revision", "source_record", "bronze_ingested_at",
    "ingestion_date",
]

ENVELOPE_SCHEMA = T.StructType([
    T.StructField("symbol", T.StringType()),
    T.StructField("source", T.StringType()),
    T.StructField("ingestion_timestamp", T.StringType()),
])

PAYLOAD_SCHEMA = T.StructType([
    T.StructField("Date", T.StringType()),
    T.StructField("Article_title", T.StringType()),
    T.StructField("Stock_symbol", T.StringType()),
    T.StructField("Url", T.StringType()),
    T.StructField("Publisher", T.StringType()),
    T.StructField("Article", T.StringType()),
    T.StructField("Lsa_summary", T.StringType()),
    T.StructField("Luhn_summary", T.StringType()),
    T.StructField("Textrank_summary", T.StringType()),
    T.StructField("Lexrank_summary", T.StringType()),
])


def validate_root(root: str) -> str:
    """Autoriser uniquement une racine de contexte connue."""
    normalized = root.rstrip("/")
    if normalized.endswith("/pilots/.") or normalized.endswith("/pilots/.."):
        raise ValueError("Les identifiants pilots/. et pilots/.. sont interdits.")
    if not ROOT_PATTERN.fullmatch(normalized):
        raise ValueError("--root doit cibler un contexte HDFS autorise.")
    return normalized


def context_paths(root: str) -> Dict[str, str]:
    """Construire les chemins fixes du contexte choisi."""
    root = validate_root(root)
    return {
        "input": f"{root}/bronze/financial_news",
        "market": f"{root}/silver/market_data",
        "silver": f"{root}/silver/financial_news",
        "rejected": f"{root}/silver/rejected/financial_news",
        "quality": f"{root}/silver/_quality/financial_news",
    }


def empty_to_null(column):
    """Transformer les cellules vides ou composees d'espaces en NULL."""
    trimmed = F.trim(column.cast("string"))
    return F.when(trimmed == "", F.lit(None).cast("string")).otherwise(trimmed)


def load_bronze(spark: SparkSession, input_path: str) -> DataFrame:
    """Lire Bronze, parser l'enveloppe et conserver les colonnes techniques."""
    bronze = spark.read.parquet(input_path)
    envelope = F.from_json(F.col("kafka_value").cast("string"), ENVELOPE_SCHEMA)
    payload = F.from_json(F.col("raw_payload"), PAYLOAD_SCHEMA)
    rows = bronze.withColumn("_envelope", envelope).withColumn("_payload", payload)

    # Chercher la première valeur renseignée après suppression des blancs en bordure.
    symbol = F.upper(F.coalesce(
        empty_to_null(F.col("_payload.Stock_symbol")),
        empty_to_null(F.col("_envelope.symbol")),
        empty_to_null(F.col("kafka_key")),
    ))
    raw_date = empty_to_null(F.col("_payload.Date"))
    source = F.coalesce(empty_to_null(F.col("_envelope.source")), empty_to_null(F.col("source")))
    ingestion_raw = empty_to_null(F.col("_envelope.ingestion_timestamp"))

    rows = rows.select(
        "*",
        symbol.alias("_symbol"),
        raw_date.alias("_date_raw"),
        empty_to_null(F.col("_payload.Article_title")).alias("_title"),
        empty_to_null(F.col("_payload.Url")).alias("_url"),
        empty_to_null(F.col("_payload.Publisher")).alias("_publisher"),
        empty_to_null(F.col("_payload.Article")).alias("_article"),
        empty_to_null(F.col("_payload.Lsa_summary")).alias("_lsa_summary"),
        empty_to_null(F.col("_payload.Luhn_summary")).alias("_luhn_summary"),
        empty_to_null(F.col("_payload.Textrank_summary")).alias("_textrank_summary"),
        empty_to_null(F.col("_payload.Lexrank_summary")).alias("_lexrank_summary"),
        source.alias("_source"),
        ingestion_raw.alias("_ingestion_timestamp_raw"),
    ).drop("_envelope", "_payload")

    # Garder la date civile des dates seules et du minuit conventionnel External.
    raw = F.col("_date_raw")
    date_only = raw.rlike(DATE_PATTERN)
    midnight = (F.col("_source") == "fnspid_external") & raw.rlike(CONVENTIONAL_MIDNIGHT)
    time_unknown = F.coalesce(date_only | midnight, F.lit(False))
    source_date = F.expr("try_cast(substring(_date_raw, 1, 10) AS DATE)")

    # Pour une heure fiable, exiger un décalage explicite et calculer la date à New York.
    normalized = F.regexp_replace(raw, r"^(\d{4}-\d{2}-\d{2}) ", "$1T")
    normalized = F.regexp_replace(normalized, r" UTC$", "Z")
    parsed_timestamp = F.when(~time_unknown & raw.rlike(ZONED_TIMESTAMP), F.try_to_timestamp(normalized))

    return (
        rows.withColumn("_source_date", source_date)
        .withColumn("_published_at", parsed_timestamp)
        .withColumn(
            "_publication_date",
            F.when(time_unknown, source_date)
            .otherwise(F.to_date(F.from_utc_timestamp(F.col("_published_at"), MARKET_TIME_ZONE))),
        )
        .withColumn("_ingestion_timestamp", F.try_to_timestamp(F.col("_ingestion_timestamp_raw")))
        .withColumn("_summary", F.coalesce("_lsa_summary", "_luhn_summary", "_textrank_summary", "_lexrank_summary"))
        .withColumn("_time_unknown", time_unknown & source_date.isNotNull())
    )


def get_nyse_calendar():
    """Charger le calendrier NYSE deja utilise par Silver Market."""
    from pandas_market_calendars import get_calendar

    return get_calendar("NYSE")


def build_nyse_schedule(spark: SparkSession, rows: DataFrame) -> DataFrame:
    """Construire les seances et les heures de cloture en UTC.

    Une marge de dix jours permet d'aligner une actualite de fin de lot sur la
    prochaine seance ouverte sans pretendre calculer une couverture historique
    au-dela des bornes observees.
    """
    schema = T.StructType([
        T.StructField("session_date", T.DateType(), False),
        T.StructField("market_open", T.TimestampType(), False),
        T.StructField("market_close", T.TimestampType(), False),
    ])
    bounds = rows.agg(F.min("_publication_date").alias("lower"), F.max("_publication_date").alias("upper")).first()
    if not bounds.lower or not bounds.upper:
        return spark.createDataFrame([], schema)
    start = bounds.lower
    end = bounds.upper + timedelta(days=10)
    schedule = get_nyse_calendar().schedule(start_date=str(start), end_date=str(end))
    values = [
        (index.date(), item.market_open.to_pydatetime(), item.market_close.to_pydatetime())
        for index, item in schedule.iterrows()
    ]
    return spark.createDataFrame(values, schema)


def align_trading_date(rows: DataFrame, schedule: DataFrame) -> DataFrame:
    """Associer chaque actualite a la seance courante ou suivante.

    Les dates seules et les heures FNSPID a minuit utilisent la premiere
    seance ouverte a partir de publication_date. Les vrais timestamps sont
    compares aux heures d'ouverture et de cloture NYSE, en UTC apres parsing.
    """
    # Comparer des instants entiers UTC, indépendamment du fuseau du processus Python.
    sessions = schedule.select("session_date", F.unix_micros("market_close").alias("close_us"))
    sessions = sessions.orderBy("session_date").collect()
    broadcast_sessions = rows.sparkSession.sparkContext.broadcast(
        ([row.session_date for row in sessions], [row.close_us for row in sessions])
    )

    def choose_trading_date(publication_date, published_at_us):
        if publication_date is None:
            return None
        dates, closes = broadcast_sessions.value
        index = bisect_left(dates, publication_date)
        if index < len(dates) and dates[index] == publication_date:
            if published_at_us is not None and published_at_us > closes[index]:
                index += 1
        return dates[index] if index < len(dates) else None

    choose = F.udf(choose_trading_date, T.DateType())
    return rows.withColumn(
        "_trading_date",
        choose(F.col("_publication_date"), F.unix_micros("_published_at")),
    )


def classify_rows(rows: DataFrame, schedule: DataFrame) -> DataFrame:
    """Ajouter les controles obligatoires, les dates et les raisons d'erreur."""
    classified = align_trading_date(rows, schedule)
    session_dates = schedule.select(
        F.col("session_date").alias("_session_date"),
        F.col("market_open").alias("_market_open"),
        F.col("market_close").alias("_market_close"),
    )
    classified = classified.join(
        session_dates,
        classified._publication_date == session_dates._session_date,
        "left",
    )
    symbol_missing = F.col("_symbol").isNull() | (F.trim(F.col("_symbol")) == "")
    title_missing = F.col("_title").isNull() | (F.trim(F.col("_title")) == "")
    date_missing = F.col("_date_raw").isNull() | (F.trim(F.col("_date_raw")) == "")
    date_invalid = ~date_missing & F.col("_source_date").isNull()
    time_invalid = F.col("_source_date").isNotNull() & F.col("_publication_date").isNull()
    source_missing = F.col("_source").isNull() | (F.trim(F.col("_source")) == "")
    ingestion_invalid = F.col("_ingestion_timestamp").isNull()
    outside_session = (
        F.col("_publication_date").isNotNull()
        & (
            F.col("_session_date").isNull()
            | (
                ~F.col("_time_unknown")
                & (
                    (F.col("_published_at") < F.col("_market_open"))
                    | (F.col("_published_at") > F.col("_market_close"))
                )
            )
        )
    )
    mandatory_missing = symbol_missing | title_missing | date_missing | source_missing | ingestion_invalid
    required_valid = (
        ~symbol_missing & ~title_missing & F.col("_publication_date").isNotNull()
        & ~source_missing & ~ingestion_invalid
    )
    reasons = F.concat_ws(
        "; ",
        F.when(symbol_missing, "missing_symbol"),
        F.when(title_missing, "missing_title"),
        F.when(date_missing, "missing_date"),
        F.when(date_invalid, "invalid_date"),
        F.when(time_invalid, "invalid_publication_time"),
        F.when(source_missing, "missing_source"),
        F.when(ingestion_invalid, "invalid_ingestion_timestamp"),
    )
    return (
        classified.withColumn("_outside_session", outside_session)
        .withColumn("_mandatory_missing", mandatory_missing)
        .withColumn("_date_invalid", date_invalid)
        .withColumn("_time_invalid", time_invalid)
        .withColumn("_required_valid", required_valid)
        .withColumn("_reason", reasons)
    )


def business_key(symbol, url, title, publication_date):
    # Distinguer les deux clés et conserver les champs séparés, même s'ils contiennent des séparateurs.
    return F.struct(
        symbol.alias("symbol"),
        F.when(url.isNotNull(), "url").otherwise("title_date").alias("kind"),
        url.alias("url"),
        F.when(url.isNull(), F.lower(F.trim(title))).alias("title"),
        F.when(url.isNull(), publication_date).alias("publication_date"),
    )


def deduplicate_valid_rows(rows: DataFrame) -> Tuple[DataFrame, DataFrame, DataFrame]:
    """Garder une ligne par cle metier et isoler les doublons."""
    valid = rows.where(F.col("_required_valid"))
    key = business_key(F.col("_symbol"), F.col("_url"), F.col("_title"), F.col("_publication_date"))
    # Signaler aussi les contradictions de dates et de champs facultatifs.
    values = F.struct("_title", "_publisher", "_article", "_summary",
                      "_published_at", "_publication_date", "_trading_date")
    prepared = valid.withColumn("_business_key", key)
    groups = prepared.groupBy("_business_key").agg(
        F.count("*").alias("_group_rows"), F.countDistinct(values).alias("_distinct_values")
    )
    window = Window.partitionBy("_business_key").orderBy(
        F.col("_ingestion_timestamp").desc_nulls_last(),
        F.col("kafka_timestamp").desc_nulls_last(),
        F.col("partition").desc_nulls_last(),
        F.col("offset").desc_nulls_last(),
    )
    ranked = prepared.join(groups, "_business_key").withColumn("_row_number", F.row_number().over(window))
    duplicate_reason = F.when(
        (F.col("_group_rows") > 1) & (F.col("_distinct_values") > 1),
        "duplicate_business_key;contradictory_duplicate_group",
    ).otherwise("duplicate_business_key")
    ranked = ranked.withColumn("_reason", duplicate_reason)
    return ranked.where(F.col("_row_number") == 1), ranked.where(F.col("_row_number") > 1), groups


def add_business_key(rows: DataFrame) -> DataFrame:
    """Ajouter la cle exacte du contrat, sans modifier le titre conserve."""
    return rows.withColumn(
        "_business_key",
        business_key(F.col("symbol"), F.col("url"), F.col("title"), F.col("publication_date")),
    )


def validate_business_keys(silver: DataFrame) -> None:
    """Verifier les deux regles de cle metier du contrat."""
    keyed = add_business_key(silver)
    if keyed.select("_business_key").dropDuplicates().count() != keyed.count():
        raise AssertionError("Cle metier dupliquee dans Silver News staging.")


def build_silver(winners: DataFrame) -> DataFrame:
    """Projeter exactement le contrat Silver News et les partitions."""
    return winners.select(
        F.col("_symbol").alias("symbol"), F.col("_published_at").alias("published_at"),
        F.col("_publication_date").alias("publication_date"), F.col("_trading_date").alias("trading_date"),
        F.col("_title").alias("title"), F.col("_url").alias("url"),
        F.col("_publisher").alias("publisher"), F.col("_article").alias("article"),
        F.col("_summary").alias("summary"),
        F.col("_source").alias("source"), F.col("_ingestion_timestamp").alias("ingestion_timestamp"),
        F.year("_publication_date").alias("year"), F.month("_publication_date").alias("month"),
    )


def build_rejections(invalid: DataFrame, duplicates: DataFrame) -> DataFrame:
    """Conserver la provenance et la raison de chaque exclusion."""
    invalid_out = invalid.withColumn("rejection_type", F.lit("invalid"))
    duplicate_out = duplicates.withColumn("rejection_type", F.lit("duplicate"))
    return invalid_out.unionByName(duplicate_out, allowMissingColumns=True).select(
        *REJECT_COLUMNS, F.col("_symbol").alias("symbol"),
        F.col("_publication_date").alias("publication_date"), F.col("_trading_date").alias("trading_date"),
        F.col("_title").alias("title"), F.col("_url").alias("url"),
        F.col("_reason").alias("reason"), "rejection_type",
    )


def load_market_keys(spark: SparkSession, market_path: str) -> DataFrame:
    """Exiger les prix Silver terminés dans le même contexte."""
    fs = hdfs_filesystem(spark)
    if not fs.exists(hdfs_path(spark, f"{market_path}/_SUCCESS")):
        raise FileNotFoundError(f"Silver Market doit être publié avant Silver News : {market_path}")
    market = spark.read.parquet(market_path)
    types = dict(market.dtypes)
    if types.get("symbol") != "string" or types.get("date") != "date":
        raise ValueError(f"Clés Silver Market incompatibles : {market_path}")
    return market.select("symbol", F.col("date").alias("trading_date")).dropDuplicates()


def metrics_dataframe(spark: SparkSession, rows: DataFrame, winners: DataFrame, duplicates: DataFrame,
                      groups: DataFrame, market_keys: DataFrame, run_id: str) -> DataFrame:
    """Produire le bilan global des controles et de la correspondance Market."""
    received = rows.count()
    rejected = rows.where(~F.col("_required_valid")).count()
    deduplicated = duplicates.count()
    conserved = winners.count()
    if received != rejected + deduplicated + conserved:
        raise AssertionError("Compteurs incoherents : received != rejected + deduplicated + conserved")
    duplicate_summary = groups.agg(
        F.coalesce(F.sum(F.when(F.col("_group_rows") > 1, F.col("_group_rows") - 1)), F.lit(0)).alias("duplicate_rows"),
        F.coalesce(F.sum(F.when(F.col("_group_rows") > 1, 1)), F.lit(0)).alias("duplicate_groups"),
        F.coalesce(F.sum(F.when((F.col("_group_rows") > 1) & (F.col("_distinct_values") > 1), 1)), F.lit(0)).alias("contradictory_duplicate_groups"),
    ).first()
    market_keys_internal = market_keys.select(
        F.col("symbol").alias("_symbol"), F.col("trading_date").alias("_trading_date")
    )
    matched = winners.join(market_keys_internal, ["_symbol", "_trading_date"], "left_semi").count()
    first_row = rows.agg(F.min("_publication_date").alias("min_date"), F.max("_publication_date").alias("max_date")).first()
    missing_fields = {
        "symbol": rows.where(F.col("_symbol").isNull()).count(),
        "published_at": rows.where(F.col("_published_at").isNull()).count(),
        "publication_date": rows.where(F.col("_publication_date").isNull()).count(),
        "trading_date": winners.where(F.col("_trading_date").isNull()).count(),
        "title": rows.where(F.col("_title").isNull()).count(),
        "url": rows.where(F.col("_url").isNull()).count(),
        "publisher": rows.where(F.col("_publisher").isNull()).count(),
        "article": rows.where(F.col("_article").isNull()).count(),
        "summary": rows.where(F.col("_summary").isNull()).count(),
        "source": rows.where(F.col("_source").isNull()).count(),
        "ingestion_timestamp": rows.where(F.col("_ingestion_timestamp").isNull()).count(),
    }
    quality = {
        "scope": "global", "run_id": run_id, "received_records": received,
        "valid_records": conserved, "rejected_records": rejected,
        "deduplicated_records": deduplicated, "rejected_output_records": rejected + deduplicated,
        "missing_symbols": rows.where(F.col("_symbol").isNull()).count(),
        "missing_titles": rows.where(F.col("_title").isNull()).count(),
        "mandatory_missing_records": rows.where(F.col("_mandatory_missing")).count(),
        "invalid_dates": rows.where(F.col("_date_invalid")).count(),
        "invalid_publication_times": rows.where(F.col("_time_invalid")).count(),
        "distinct_symbols": rows.where(F.col("_symbol").isNotNull()).select("_symbol").distinct().count(),
        "outside_session_records": rows.where(F.col("_outside_session")).count(),
        "unknown_publication_time_records": rows.where(F.col("_time_unknown")).count(),
        "without_trading_date": winners.where(F.col("_trading_date").isNull()).count(),
        "article_empty_records": rows.where(F.col("_article").isNull()).count(),
        "summary_empty_records": rows.where(F.col("_summary").isNull()).count(),
        "matched_market_records": matched, "unmatched_market_records": conserved - matched,
        "match_rate": (matched / conserved) if conserved else None,
        "duplicate_rows": int(duplicate_summary.duplicate_rows),
        "duplicate_groups": int(duplicate_summary.duplicate_groups),
        "contradictory_duplicate_groups": int(duplicate_summary.contradictory_duplicate_groups),
        "min_publication_date": str(first_row.min_date) if first_row.min_date else None,
        "max_publication_date": str(first_row.max_date) if first_row.max_date else None,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    for field, count in missing_fields.items():
        quality[f"missing_{field}"] = count
        # Les séances manquantes sont mesurées sur les actualités conservées.
        total = conserved if field == "trading_date" else received
        quality[f"missing_rate_{field}"] = count / total if total else None
    source_rows = [
        {"scope": "source", "source": row["_source"], "news_count": row["count"], "run_id": run_id}
        for row in rows.where(F.col("_source").isNotNull()).groupBy("_source").count().collect()
    ]
    schema = T.StructType([
        T.StructField("scope", T.StringType()), T.StructField("run_id", T.StringType()),
        T.StructField("source", T.StringType()), T.StructField("news_count", T.LongType()),
        *[T.StructField(name, T.LongType()) for name in (
            "received_records", "valid_records", "rejected_records", "deduplicated_records",
            "rejected_output_records", "missing_symbols", "missing_titles", "mandatory_missing_records", "invalid_dates",
            "invalid_publication_times",
            "distinct_symbols", "outside_session_records", "without_trading_date",
            "article_empty_records", "summary_empty_records", "matched_market_records",
            "unmatched_market_records", "duplicate_rows", "duplicate_groups",
            "contradictory_duplicate_groups", "unknown_publication_time_records",
            *[f"missing_{field}" for field in missing_fields])],
        *[T.StructField(f"missing_rate_{field}", T.DoubleType()) for field in missing_fields],
        T.StructField("match_rate", T.DoubleType()), T.StructField("min_publication_date", T.StringType()),
        T.StructField("max_publication_date", T.StringType()), T.StructField("created_at_utc", T.StringType()),
    ])
    quality["source"] = None
    quality["news_count"] = None
    return spark.createDataFrame([quality] + source_rows, schema)


def validate_staging_outputs(spark: SparkSession, staged: Dict[str, str]) -> None:
    """Relire les sorties staging et verifier schemas, compteurs et cle."""
    silver = spark.read.parquet(staged["silver"])
    rejected = spark.read.parquet(staged["rejected"])
    quality = spark.read.json(staged["quality"])
    required = ("symbol", "publication_date", "title", "source", "ingestion_timestamp", "year", "month")
    validate_silver_schema(silver, SILVER_TYPES, required, "publication_date")
    validate_business_keys(silver)
    global_metrics = quality.where(F.col("scope") == "global").take(2)
    if len(global_metrics) != 1:
        raise AssertionError("Le bilan qualité global est absent ou dupliqué.")
    metrics = global_metrics[0]
    if (
        metrics.valid_records != silver.count()
        or metrics.rejected_output_records != rejected.count()
        or metrics.received_records != metrics.valid_records + metrics.rejected_records + metrics.deduplicated_records
    ):
        raise AssertionError("Compteurs incoherents dans le staging.")


def create_spark() -> SparkSession:
    """Fixer explicitement le fuseau Spark a UTC."""
    return (
        SparkSession.builder.appName("News Bronze vers Silver")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.timestampType", "TIMESTAMP_LTZ")
        .getOrCreate()
    )


def parse_args(argv=None):
    """Lire les arguments du traitement batch."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True)
    parser.add_argument("--overwrite", action="store_true")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    """Executer le pipeline News complet."""
    args = parse_args(argv)
    paths, run_id = context_paths(args.root), uuid.uuid4().hex
    spark = create_spark()
    try:
        with lock_context(spark, paths, run_id):
            # Contrôler Market avant de lire Bronze et partager les lignes classées.
            assert_outputs_available(spark, paths, args.overwrite)
            market_keys = load_market_keys(spark, paths["market"])
            rows = load_bronze(spark, paths["input"])
            schedule = build_nyse_schedule(spark, rows)
            classified = classify_rows(rows, schedule).persist()
            winners, duplicates, groups = deduplicate_valid_rows(classified)
            silver = build_silver(winners)
            rejected = build_rejections(classified.where(~F.col("_required_valid")), duplicates)
            quality = metrics_dataframe(spark, classified, winners, duplicates, groups, market_keys, run_id)
            # Relire les résultats de cette exécution avant de les rendre visibles.
            staged = prepare_staging_directories(spark, paths, run_id)
            write_silver(silver, staged["silver"])
            rejected.write.mode("errorifexists").parquet(staged["rejected"])
            quality.write.mode("errorifexists").json(staged["quality"])
            validate_staging_outputs(spark, staged)
            publish_outputs(spark, paths, staged, run_id, args.overwrite)
            print(f"Publication Silver News reussie : {run_id}")
            return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
