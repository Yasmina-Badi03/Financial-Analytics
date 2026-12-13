"""Construire Silver Market a partir de Bronze Parquet.

Le traitement est batch et relit un contexte HDFS complet. Les metadonnees
techniques restent dans les rejets ; Silver ne contient que le contrat metier.
"""

from __future__ import annotations

import argparse
import re
import uuid
from datetime import date, datetime, timezone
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
)


MAX_FINITE = 1.7976931348623157e308
SILVER_TYPES = (
    ("symbol", "string"), ("date", "date"), ("open", "double"), ("high", "double"),
    ("low", "double"), ("close", "double"), ("volume", "bigint"), ("adjusted_close", "double"),
    ("source", "string"), ("ingestion_timestamp", "timestamp"), ("year", "int"), ("month", "int"),
)
ROOT_PATTERN = re.compile(
    r"^hdfs://namenode:9000/datalake/"
    r"(?:development|final|demo|pilots/[A-Za-z0-9_-][A-Za-z0-9_.-]*)$"
)

ENVELOPE_SCHEMA = T.StructType(
    [
        T.StructField("symbol", T.StringType()),
        T.StructField("source", T.StringType()),
        T.StructField("ingestion_timestamp", T.StringType()),
    ]
)

PAYLOAD_SCHEMA = T.StructType(
    [
        T.StructField("date", T.StringType()),
        T.StructField("open", T.StringType()),
        T.StructField("high", T.StringType()),
        T.StructField("low", T.StringType()),
        T.StructField("close", T.StringType()),
        T.StructField("adj close", T.StringType()),
        T.StructField("volume", T.StringType()),
    ]
)

REJECT_COLUMNS = [
    "topic",
    "partition",
    "offset",
    "kafka_key",
    "kafka_value",
    "kafka_timestamp",
    "raw_payload",
    "raw_payload_extracted",
    "source",
    "source_file",
    "source_line",
    "bronze_ingested_at",
    "ingestion_date",
]


def validate_root(root: str) -> str:
    """Valider la racine d'un contexte avant toute lecture ou ecriture."""
    normalized = root.rstrip("/")
    if normalized.endswith("/pilots/.") or normalized.endswith("/pilots/.."):
        raise ValueError("Les identifiants pilots/. et pilots/.. sont interdits.")
    if not ROOT_PATTERN.fullmatch(normalized):
        raise ValueError(
            "--root doit cibler un contexte HDFS autorise sous "
            "hdfs://namenode:9000/datalake."
        )
    return normalized


def context_paths(root: str) -> Dict[str, str]:
    """Construire des chemins fixes afin d'interdire une destination arbitraire."""
    root = validate_root(root)
    return {
        "input": f"{root}/bronze/market_data",
        "silver": f"{root}/silver/market_data",
        "rejected": f"{root}/silver/rejected/market_data",
        "quality": f"{root}/silver/_quality/market_data",
    }


def load_bronze(spark: SparkSession, input_path: str) -> DataFrame:
    """Lire Bronze et convertir les champs bruts en colonnes candidates."""
    bronze = spark.read.parquet(input_path)
    envelope = F.from_json(F.col("kafka_value").cast("string"), ENVELOPE_SCHEMA)
    payload = F.from_json(F.col("raw_payload"), PAYLOAD_SCHEMA)

    rows = (
        bronze.withColumn("_envelope", envelope)
        .withColumn("_payload", payload)
        .select(
            "*",
            F.upper(
                F.trim(F.coalesce(F.col("_envelope.symbol"), F.col("kafka_key").cast("string")))
            ).alias("_symbol"),
            F.trim(F.col("_payload.date")).alias("_date_raw"),
            F.trim(F.col("_payload.open")).alias("_open_raw"),
            F.trim(F.col("_payload.high")).alias("_high_raw"),
            F.trim(F.col("_payload.low")).alias("_low_raw"),
            F.trim(F.col("_payload.close")).alias("_close_raw"),
            F.trim(F.col("_payload.volume")).alias("_volume_raw"),
            F.trim(F.col("_payload.`adj close`")).alias("_adjusted_close_raw"),
            F.coalesce(F.col("_envelope.source"), F.col("source")).alias("_source"),
            F.trim(F.col("_envelope.ingestion_timestamp")).alias(
                "_ingestion_timestamp_raw"
            ),
        )
        .drop("_envelope", "_payload")
    )
    # Une cellule invalide devient un motif de rejet, même en mode ANSI.
    date_is_strict = F.col("_date_raw").rlike(r"^\d{4}-\d{2}-\d{2}$")
    volume_is_integer = F.col("_volume_raw").rlike(r"^-?\d+$")
    return (
        rows.withColumn(
            "_date",
            F.when(date_is_strict, F.expr("try_cast(_date_raw AS DATE)"))
            .otherwise(F.lit(None).cast("date")),
        )
        .withColumn("_open", F.expr("try_cast(_open_raw AS DOUBLE)"))
        .withColumn("_high", F.expr("try_cast(_high_raw AS DOUBLE)"))
        .withColumn("_low", F.expr("try_cast(_low_raw AS DOUBLE)"))
        .withColumn("_close", F.expr("try_cast(_close_raw AS DOUBLE)"))
        .withColumn(
            "_volume",
            F.when(volume_is_integer, F.expr("try_cast(_volume_raw AS BIGINT)"))
            .otherwise(F.lit(None).cast("long")),
        )
        .withColumn("_adjusted_close", F.expr("try_cast(_adjusted_close_raw AS DOUBLE)"))
        .withColumn(
            "_ingestion_timestamp", F.try_to_timestamp(F.col("_ingestion_timestamp_raw"))
        )
    )


def finite_positive(column):
    """Retourner une condition Spark pour un nombre fini strictement positif."""
    return (
        column.isNotNull()
        & ~F.isnan(column)
        & (column > F.lit(0.0))
        & (column <= F.lit(MAX_FINITE))
    )


def build_nyse_calendar(spark: SparkSession, rows: DataFrame) -> DataFrame:
    """Generer les seances NYSE entre les bornes observees de chaque symbole.

    La borne est inclusive et calculee apres parsing de symbol et date. Cette
    limite signifie qu'une absence avant la premiere ou apres la derniere date
    observee d'un symbole n'est pas declaree comme une seance manquante.
    """
    calendar_schema = T.StructType(
        [T.StructField("symbol", T.StringType(), False), T.StructField("date", T.DateType(), False)]
    )
    bounds = (
        rows.where(
            F.col("_symbol").isNotNull()
            & (F.trim(F.col("_symbol")) != "")
            & F.col("_date").isNotNull()
        )
        .groupBy("_symbol")
        .agg(F.min("_date").alias("lower_bound"), F.max("_date").alias("upper_bound"))
        .collect()
    )
    if not bounds:
        return spark.createDataFrame([], calendar_schema)

    nyse = get_nyse_calendar()
    sessions = []
    for bound in bounds:
        schedule = nyse.schedule(
            start_date=str(bound.lower_bound), end_date=str(bound.upper_bound)
        )
        sessions.extend((bound._symbol, session.date()) for session in schedule.index)
    return spark.createDataFrame(sessions, calendar_schema).dropDuplicates(["symbol", "date"])


def get_nyse_calendar():
    """Charger le calendrier NYSE, isole pour faciliter les tests unitaires."""
    from pandas_market_calendars import get_calendar

    return get_calendar("NYSE")


def classify_rows(rows: DataFrame, calendar: DataFrame) -> DataFrame:
    """Ajouter les controles obligatoires et les raisons de rejet.

    Une date non strictement conforme au format FNSPID ``yyyy-MM-dd`` est
    invalide. Les prix hors séance NYSE sont conservés dans les rejets.
    """
    session_dates = calendar.select(
        F.col("symbol").alias("_calendar_symbol"),
        F.col("date").alias("_calendar_date"),
    )
    classified = rows.join(
        session_dates,
        (rows._symbol == session_dates._calendar_symbol)
        & (rows._date == session_dates._calendar_date),
        "left",
    )
    symbol_missing = F.col("_symbol").isNull() | (F.trim(F.col("_symbol")) == "")
    date_missing = F.col("_date_raw").isNull() | (F.col("_date_raw") == "")
    date_invalid = ~date_missing & F.col("_date").isNull()
    date_present = ~symbol_missing & F.col("_date").isNotNull()
    open_missing = F.col("_open_raw").isNull() | (F.col("_open_raw") == "")
    high_missing = F.col("_high_raw").isNull() | (F.col("_high_raw") == "")
    low_missing = F.col("_low_raw").isNull() | (F.col("_low_raw") == "")
    close_missing = F.col("_close_raw").isNull() | (F.col("_close_raw") == "")
    volume_missing = F.col("_volume_raw").isNull() | (F.col("_volume_raw") == "")
    source_missing = F.col("_source").isNull() | (F.trim(F.col("_source")) == "")
    ingestion_missing = (
        F.col("_ingestion_timestamp_raw").isNull()
        | (F.col("_ingestion_timestamp_raw") == "")
    )
    open_invalid = ~open_missing & ~finite_positive(F.col("_open"))
    high_invalid = ~high_missing & ~finite_positive(F.col("_high"))
    low_invalid = ~low_missing & ~finite_positive(F.col("_low"))
    close_invalid = ~close_missing & ~finite_positive(F.col("_close"))
    volume_invalid = ~volume_missing & (
        ~F.col("_volume_raw").rlike(r"^-?\d+$")
        | F.col("_volume").isNull()
        | (F.col("_volume") < 0)
    )
    outside_session = date_present & F.col("_calendar_date").isNull()
    adjusted_present = (
        F.col("_adjusted_close_raw").isNotNull()
        & (F.col("_adjusted_close_raw") != "")
    )
    adjusted_invalid = adjusted_present & ~finite_positive(F.col("_adjusted_close"))
    mandatory_missing = (
        symbol_missing
        | date_missing
        | open_missing
        | high_missing
        | low_missing
        | close_missing
        | volume_missing
        | source_missing
        | ingestion_missing
    )
    required_valid = (
        ~symbol_missing
        & F.col("_date").isNotNull()
        & ~date_invalid
        & ~open_missing
        & ~high_missing
        & ~low_missing
        & ~close_missing
        & ~volume_missing
        & ~source_missing
        & ~ingestion_missing
        & ~open_invalid
        & ~high_invalid
        & ~low_invalid
        & ~close_invalid
        & ~volume_invalid
        & F.col("_ingestion_timestamp").isNotNull()
        & (F.col("_high") >= F.col("_open"))
        & (F.col("_high") >= F.col("_close"))
        & (F.col("_high") >= F.col("_low"))
        & (F.col("_low") <= F.col("_open"))
        & (F.col("_low") <= F.col("_close"))
        & (F.col("_low") <= F.col("_high"))
        & ~outside_session
    )
    reasons = F.concat_ws(
        "; ",
        F.when(symbol_missing, "missing_symbol"),
        F.when(date_missing, "missing_date"),
        F.when(date_invalid, "invalid_date"),
        F.when(open_missing, "missing_open"),
        F.when(high_missing, "missing_high"),
        F.when(low_missing, "missing_low"),
        F.when(close_missing, "missing_close"),
        F.when(volume_missing, "missing_volume"),
        F.when(open_invalid, "invalid_open"),
        F.when(high_invalid, "invalid_high"),
        F.when(low_invalid, "invalid_low"),
        F.when(close_invalid, "invalid_close"),
        F.when(volume_invalid, "invalid_volume"),
        F.when(source_missing, "missing_source"),
        F.when(ingestion_missing | F.col("_ingestion_timestamp").isNull(), "invalid_ingestion_timestamp"),
        F.when(
            (F.col("_high") < F.col("_open"))
            | (F.col("_high") < F.col("_close"))
            | (F.col("_high") < F.col("_low"))
            | (F.col("_low") > F.col("_open"))
            | (F.col("_low") > F.col("_close"))
            | (F.col("_low") > F.col("_high")),
            "inconsistent_ohlc",
        ),
        F.when(outside_session, "outside_nyse_session"),
    )
    return (
        classified.withColumn("_outside_nyse_session", outside_session)
        .withColumn("_adjusted_close_invalid", adjusted_invalid)
        .withColumn("_mandatory_missing", mandatory_missing)
        .withColumn("_date_invalid", date_invalid)
        .withColumn("_ohlc_inconsistent", (
            (F.col("_high") < F.col("_open"))
            | (F.col("_high") < F.col("_close"))
            | (F.col("_high") < F.col("_low"))
            | (F.col("_low") > F.col("_open"))
            | (F.col("_low") > F.col("_close"))
            | (F.col("_low") > F.col("_high"))
        ))
        .withColumn("_required_valid", required_valid)
        .withColumn("_reason", reasons)
    )


def deduplicate_valid_rows(rows: DataFrame) -> Tuple[DataFrame, DataFrame, DataFrame]:
    """Retourner gagnants, doublons et contradictions.

    Les contradictions sont calculees apres normalisation de adjusted_close :
    une valeur invalide deja remplacee par NULL est comparee comme NULL.
    """
    valid = rows.where(F.col("_required_valid"))
    # Comparer les valeurs typées, avec la clôture ajustée normalisée comme dans Silver.
    values = F.struct(
        "_open", "_high", "_low", "_close", "_volume",
        F.when(~F.col("_adjusted_close_invalid"), F.col("_adjusted_close")).alias("adjusted_close"),
    )
    grouped = valid.groupBy("_symbol", "_date").agg(
        F.count("*").alias("_group_rows"),
        F.countDistinct(values).alias("_distinct_values"),
    )
    window = Window.partitionBy("_symbol", "_date").orderBy(
        F.col("_ingestion_timestamp").desc_nulls_last(),
        F.col("kafka_timestamp").desc_nulls_last(),
        F.col("partition").desc_nulls_last(),
        F.col("offset").desc_nulls_last(),
    )
    ranked = (
        valid.join(grouped, ["_symbol", "_date"], "left")
        .withColumn("_row_number", F.row_number().over(window))
        .withColumn(
            "_reason",
            F.when(
                (F.col("_group_rows") > 1) & (F.col("_distinct_values") > 1),
                F.lit("duplicate_business_key;contradictory_duplicate_group"),
            ).otherwise(F.lit("duplicate_business_key")),
        )
    )
    winners = ranked.where(F.col("_row_number") == 1)
    duplicates = ranked.where(F.col("_row_number") > 1)
    return winners, duplicates, grouped


def build_silver(winners: DataFrame) -> DataFrame:
    """Projeter exactement les colonnes Silver du contrat et le partitionnement."""
    return winners.select(
        F.col("_symbol").alias("symbol"),
        F.col("_date").alias("date"),
        F.col("_open").alias("open"),
        F.col("_high").alias("high"),
        F.col("_low").alias("low"),
        F.col("_close").alias("close"),
        F.col("_volume").alias("volume"),
        F.when(F.col("_adjusted_close_invalid"), F.lit(None).cast("double"))
        .otherwise(F.col("_adjusted_close"))
        .alias("adjusted_close"),
        F.col("_source").alias("source"),
        F.col("_ingestion_timestamp").alias("ingestion_timestamp"),
        F.year("_date").alias("year"),
        F.month("_date").alias("month"),
    )


def build_rejections(invalid: DataFrame, duplicates: DataFrame) -> DataFrame:
    """Conserver les metadonnees techniques et les raisons des lignes exclues."""
    invalid_out = invalid.withColumn("rejection_type", F.lit("invalid"))
    duplicate_out = duplicates.withColumn("rejection_type", F.lit("duplicate"))
    return invalid_out.unionByName(duplicate_out, allowMissingColumns=True).select(
        *REJECT_COLUMNS,
        F.col("_symbol").alias("symbol"),
        F.col("_date").alias("date"),
        F.col("_reason").alias("reason"),
        "rejection_type",
    )


def quality_invariants(received: int, rejected: int, deduplicated: int, conserved: int) -> None:
    """Verifier la conservation exacte des compteurs de lignes."""
    if received != rejected + deduplicated + conserved:
        raise AssertionError(
            "Compteurs incoherents : received != rejected + deduplicated + conserved"
        )


def session_invariant(expected: int, observed: int, missing: int) -> None:
    """Verifier que les compteurs concernent uniquement les seances NYSE."""
    if expected != observed + missing:
        raise AssertionError(
            "Compteurs de seances incoherents : expected != observed + missing"
        )


def metrics_dataframe(
    spark: SparkSession,
    rows: DataFrame,
    winners: DataFrame,
    duplicates: DataFrame,
    groups: DataFrame,
    calendar: DataFrame,
    outside_count: int,
    run_id: str,
) -> DataFrame:
    """Calculer les indicateurs qualité globaux et par symbole."""
    received = rows.count()
    rejected = rows.where(~F.col("_required_valid")).count()
    conserved = winners.count()
    deduplicated = duplicates.count()
    quality_invariants(received, rejected, deduplicated, conserved)

    duplicate_summary = groups.agg(
        F.coalesce(F.sum(F.when(F.col("_group_rows") > 1, F.col("_group_rows") - 1)), F.lit(0)).alias("duplicates"),
        F.coalesce(F.sum(F.when((F.col("_group_rows") > 1) & (F.col("_distinct_values") > 1), 1)), F.lit(0)).alias("contradictory_groups"),
        F.coalesce(F.sum(F.when(F.col("_group_rows") > 1, 1)), F.lit(0)).alias("duplicate_groups"),
    ).first()
    observed = winners.select(
        F.col("_symbol").alias("symbol"), F.col("_date").alias("date")
    ).dropDuplicates()
    # Agréger les séances en une passe avant de produire les bilans par symbole.
    coverage = calendar.join(observed.withColumn("_observed", F.lit(1)), ["symbol", "date"], "left")
    coverage = coverage.groupBy("symbol").agg(
        F.count("*").alias("expected"), F.count("_observed").alias("observed")
    ).collect()
    expected_sessions = sum(row.expected for row in coverage)
    observed_sessions = observed.count()
    missing_sessions = sum(row.expected - row.observed for row in coverage)
    session_invariant(expected_sessions, observed_sessions, missing_sessions)
    first_row = rows.agg(F.min("_date").alias("min_date"), F.max("_date").alias("max_date")).first()
    global_metrics = {
        "scope": "global",
        "symbol": None,
        "run_id": run_id,
        "received_records": received,
        "rejected_records": rejected,
        "deduplicated_records": deduplicated,
        "conserved_records": conserved,
        "rejected_output_records": rejected + deduplicated,
        "mandatory_missing_records": rows.where(F.col("_mandatory_missing")).count(),
        "invalid_dates": rows.where(F.col("_date_invalid")).count(),
        "ohlc_inconsistent_records": rows.where(F.col("_ohlc_inconsistent")).count(),
        "missing_adjusted_close": rows.where(
            F.col("_adjusted_close_raw").isNull() | (F.col("_adjusted_close_raw") == "")
        ).count(),
        "distinct_symbols": rows.where(
            F.col("_symbol").isNotNull() & (F.trim(F.col("_symbol")) != "")
        ).select("_symbol").distinct().count(),
        "invalid_adjusted_close_replaced_by_null": rows.where(F.col("_adjusted_close_invalid")).count(),
        "zero_volumes": rows.where(F.col("_volume") == 0).count(),
        "negative_volumes": rows.where(F.col("_volume") < 0).count(),
        "outside_nyse_session_records": outside_count,
        "duplicate_rows": int(duplicate_summary.duplicates),
        "duplicate_groups": int(duplicate_summary.duplicate_groups),
        "contradictory_duplicate_groups": int(duplicate_summary.contradictory_groups),
        "expected_sessions": expected_sessions,
        "observed_sessions": observed_sessions,
        "missing_sessions": missing_sessions,
        "min_date": str(first_row.min_date) if first_row.min_date else None,
        "max_date": str(first_row.max_date) if first_row.max_date else None,
        "created_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    per_symbol = []
    metric_names = (
        "received_records",
        "rejected_records",
        "deduplicated_records",
        "conserved_records",
        "rejected_output_records",
        "mandatory_missing_records",
        "invalid_dates",
        "ohlc_inconsistent_records",
        "missing_adjusted_close",
        "distinct_symbols",
        "invalid_adjusted_close_replaced_by_null",
        "zero_volumes",
        "negative_volumes",
        "outside_nyse_session_records",
        "duplicate_rows",
        "duplicate_groups",
        "contradictory_duplicate_groups",
        "expected_sessions",
        "observed_sessions",
        "missing_sessions",
    )
    for row in coverage:
        symbol_metrics = {name: None for name in metric_names}
        symbol_metrics.update(
            {
                "scope": "symbol",
                "symbol": row.symbol,
                "run_id": run_id,
                "expected_sessions": row.expected,
                "observed_sessions": row.observed,
                "missing_sessions": row.expected - row.observed,
                "min_date": None,
                "max_date": None,
                "created_at_utc": None,
            }
        )
        per_symbol.append(symbol_metrics)
    quality_schema = T.StructType(
        [
            T.StructField("scope", T.StringType()),
            T.StructField("symbol", T.StringType()),
            T.StructField("run_id", T.StringType()),
            *[
                T.StructField(name, T.LongType())
                for name in (
                    "received_records",
                    "rejected_records",
                    "deduplicated_records",
                    "conserved_records",
                    "rejected_output_records",
                    "mandatory_missing_records",
                    "invalid_dates",
                    "ohlc_inconsistent_records",
                    "missing_adjusted_close",
                    "distinct_symbols",
                    "invalid_adjusted_close_replaced_by_null",
                    "zero_volumes",
                    "negative_volumes",
                    "outside_nyse_session_records",
                    "duplicate_rows",
                    "duplicate_groups",
                    "contradictory_duplicate_groups",
                    "expected_sessions",
                    "observed_sessions",
                    "missing_sessions",
                )
            ],
            T.StructField("min_date", T.StringType()),
            T.StructField("max_date", T.StringType()),
            T.StructField("created_at_utc", T.StringType()),
        ]
    )
    return spark.createDataFrame([global_metrics] + per_symbol, quality_schema)


def validate_staging_outputs(
    spark: SparkSession,
    staged: Dict[str, str],
) -> None:
    """Relire staging, verifier schemas, compteurs et unicite de la cle."""
    silver = spark.read.parquet(staged["silver"])
    rejected = spark.read.parquet(staged["rejected"])
    quality = spark.read.json(staged["quality"])
    required = [name for name, _ in SILVER_TYPES if name != "adjusted_close"]
    validate_silver_schema(silver, SILVER_TYPES, required, "date")
    if silver.select("symbol", "date").dropDuplicates().count() != silver.count():
        raise AssertionError("Cle metier dupliquee dans Silver staging.")
    global_quality = quality.where(F.col("scope") == "global").collect()
    if len(global_quality) != 1:
        raise AssertionError("Le bilan qualité global est absent ou duplique.")
    metrics = global_quality[0].asDict()
    if metrics["conserved_records"] != silver.count():
        raise AssertionError("conserved_records ne correspond pas a Silver staging.")
    if metrics["rejected_output_records"] != rejected.count():
        raise AssertionError("rejected_output_records ne correspond pas aux rejets staging.")
    quality_invariants(
        metrics["received_records"], metrics["rejected_records"],
        metrics["deduplicated_records"], metrics["conserved_records"],
    )
    if metrics["expected_sessions"] != metrics["observed_sessions"] + metrics["missing_sessions"]:
        raise AssertionError("Invariant des seances invalide dans le staging.")


def create_spark() -> SparkSession:
    """Creer Spark avec UTC explicitement fixe."""
    return (
        SparkSession.builder.appName("Market Bronze vers Silver")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.timestampType", "TIMESTAMP_LTZ")
        .getOrCreate()
    )


def parse_args(argv=None):
    """Lire les arguments du traitement batch."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, help="Racine HDFS du contexte.")
    parser.add_argument("--overwrite", action="store_true", help="Remplacer Silver apres staging valide.")
    return parser.parse_args(argv)


def main(argv=None) -> int:
    """Executer la lecture, la qualite, la projection et la publication."""
    args = parse_args(argv)
    paths = context_paths(args.root)
    run_id = uuid.uuid4().hex
    spark = create_spark()
    try:
        with lock_context(spark, paths, run_id):
            # Construire le calendrier et partager les contrôles entre métriques et écritures.
            assert_outputs_available(spark, paths, args.overwrite)
            rows = load_bronze(spark, paths["input"])
            calendar = build_nyse_calendar(spark, rows)
            classified = classify_rows(rows, calendar).persist()
            winners, duplicates, groups = deduplicate_valid_rows(classified)
            invalid = classified.where(~F.col("_required_valid"))
            outside_count = classified.where(F.col("_outside_nyse_session")).count()
            silver = build_silver(winners)
            rejections = build_rejections(invalid, duplicates)
            quality = metrics_dataframe(
                spark, classified, winners, duplicates, groups, calendar, outside_count, run_id
            )

            # Relire les trois sorties de staging avant la publication HDFS.
            staged = prepare_staging_directories(spark, paths, run_id)
            write_silver(silver, staged["silver"])
            rejections.write.mode("errorifexists").parquet(staged["rejected"])
            quality.write.mode("errorifexists").json(staged["quality"])
            validate_staging_outputs(spark, staged)
            publish_outputs(spark, paths, staged, run_id, args.overwrite)
            print(f"Publication Silver Market reussie : {run_id}")
            return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
