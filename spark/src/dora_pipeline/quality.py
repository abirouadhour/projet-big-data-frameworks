"""Règles de qualité : rejets (ligne inutilisable) et warnings (ligne suspecte gardée).

Rejets, évalués dans cet ordre (la première règle violée donne la raison) :
  corrupt_record       la ligne ne respecte pas le schéma (colonnes, types)
  missing_mandatory    un champ obligatoire est vide
  invalid_event_ts     event_ts n'est pas au format yyyy-MM-ddTHH:mm:ss
  event_date_mismatch  event_date ne correspond ni au dossier de partition ni à event_ts
  invalid_status_code  status_code hors de l'intervalle HTTP 100-599
  negative_measure     temps de réponse, octets ou nombre de tentatives négatif
  unknown_app_id       application absente du référentiel applications
  duplicate_event_id   event_id déjà vu dans l'exécution (on garde la première occurrence)

Warnings (colonnes booléennes warn_*, calculées après enrichissement, voir transforms) :
  warn_event_before_deploy   l'événement est antérieur à la date de son déploiement
  warn_error_code_mismatch   error_code incohérent avec status_code
  warn_unknown_deployment    deployment_id absent du référentiel ou d'une autre application
  warn_sla_flag_mismatch     is_sla_breach différent de response_time_ms > sla_ms
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from dora_pipeline.schemas import CORRUPT_COL, MANDATORY_LOG_FIELDS

TS_FORMAT = "yyyy-MM-dd'T'HH:mm:ss"

REJECT_RULES = [
    "corrupt_record",
    "missing_mandatory",
    "invalid_event_ts",
    "event_date_mismatch",
    "invalid_status_code",
    "negative_measure",
    "unknown_app_id",
    "duplicate_event_id",
]

WARNING_COLUMNS = [
    "warn_event_before_deploy",
    "warn_error_code_mismatch",
    "warn_unknown_deployment",
    "warn_sla_flag_mismatch",
]


def flag_rejects(logs, applications):
    """Ajoute ``event_timestamp`` et ``reject_reason`` (nulle si la ligne est valide)."""
    known_apps = applications.select(F.col("app_id").alias("_ref_app_id")).distinct()

    df = (
        logs
        .withColumn("event_timestamp", F.to_timestamp("event_ts", TS_FORMAT))
        .join(F.broadcast(known_apps), F.col("app_id") == F.col("_ref_app_id"), "left")
    )

    missing = None
    for c in MANDATORY_LOG_FIELDS:
        cond = F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == "")
        missing = cond if missing is None else (missing | cond)

    date_mismatch = (
        (F.col("event_date") != F.col("partition_date"))
        | (F.to_date("event_timestamp").cast("string") != F.col("event_date"))
    )
    negative = (
        (F.col("response_time_ms") < 0)
        | (F.coalesce(F.col("bytes_in"), F.lit(0)) < 0)
        | (F.coalesce(F.col("bytes_out"), F.lit(0)) < 0)
        | (F.coalesce(F.col("retry_count"), F.lit(0)) < 0)
    )

    reason = (
        F.when(F.col(CORRUPT_COL).isNotNull(), "corrupt_record")
        .when(missing, "missing_mandatory")
        .when(F.col("event_timestamp").isNull(), "invalid_event_ts")
        .when(date_mismatch, "event_date_mismatch")
        .when(~F.col("status_code").between(100, 599), "invalid_status_code")
        .when(negative, "negative_measure")
        .when(F.col("_ref_app_id").isNull(), "unknown_app_id")
    )
    df = df.withColumn("reject_reason", reason).drop("_ref_app_id")

    # Doublons : seulement parmi les lignes qui passent les autres règles.
    w = Window.partitionBy("event_id").orderBy("partition_date", "source_file", "event_ts")
    df = (
        df.withColumn(
            "_rank",
            F.when(F.col("reject_reason").isNull(), F.row_number().over(w)),
        )
        .withColumn(
            "reject_reason",
            F.when(F.col("_rank") > 1, F.lit("duplicate_event_id")).otherwise(F.col("reject_reason")),
        )
        .drop("_rank")
    )
    return df


def split_valid_and_rejected(df):
    """Sépare les lignes valides des rejets.

    Les rejets gardent toutes les colonnes lues, la ligne brute éventuelle
    (``raw_line``), le fichier source et la raison ``reject_reason``.
    """
    valid = df.filter(F.col("reject_reason").isNull()).drop("reject_reason", CORRUPT_COL)
    rejected = (
        df.filter(F.col("reject_reason").isNotNull())
        .withColumnRenamed("event_date", "event_date_raw")
        # Les rejets sont rangés sous la date du dossier lu (la seule date fiable).
        .withColumn("event_date", F.col("partition_date"))
        .withColumnRenamed(CORRUPT_COL, "raw_line")
    )
    return valid, rejected


def build_quality_daily(valid_enriched, rejected, run_id):
    """Compteurs par jour, application et contrôle (format long, interrogeable dans Hive)."""
    totals = valid_enriched.groupBy("event_date", "app_id").agg(F.count("*").alias("valid_events"))

    warnings = valid_enriched.groupBy("event_date", "app_id").agg(
        *[F.sum(F.col(c).cast("int")).alias(c) for c in WARNING_COLUMNS]
    )
    stack_expr = "stack({n}, {pairs}) as (check_name, failed_count)".format(
        n=len(WARNING_COLUMNS),
        pairs=", ".join(f"'{c}', {c}" for c in WARNING_COLUMNS),
    )
    warn_long = (
        warnings.selectExpr("event_date", "app_id", stack_expr)
        .withColumn("check_type", F.lit("warning"))
        .join(totals, ["event_date", "app_id"], "left")
    )

    rej_long = (
        rejected.groupBy("event_date", "app_id", F.col("reject_reason").alias("check_name"))
        .agg(F.count("*").alias("failed_count"))
        .withColumn("check_type", F.lit("reject"))
        .join(totals, ["event_date", "app_id"], "left")
    )

    cols = ["event_date", "app_id", "check_type", "check_name", "failed_count", "valid_events"]
    return (
        warn_long.select(*cols)
        .unionByName(rej_long.select(*cols))
        .withColumn("valid_events", F.coalesce("valid_events", F.lit(0)).cast("long"))
        .withColumn("failed_count", F.col("failed_count").cast("long"))
        .withColumn(
            "failed_pct",
            F.round(F.when(F.col("valid_events") > 0, 100.0 * F.col("failed_count") / F.col("valid_events")), 3),
        )
        .withColumn("run_id", F.lit(run_id))
    )
