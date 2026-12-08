"""Enrichissement des logs valides avec les référentiels (jointures broadcast).

Les six référentiels font quelques Ko : on les diffuse (broadcast) à chaque
tâche, ce qui évite tout shuffle des événements.
"""
from pyspark.sql import functions as F

HDFS_EVENTS_DIR = "processed/events_enriched"
HIVE_EVENTS_TABLE = "events_enriched"   # table Hive ; la base est passée par --hive-db


def enrich_events(valid, refs, base_path, hive_db):
    apps = refs["applications"].select(
        "app_id", "app_name",
        F.col("criticality").alias("app_criticality"),
        "runtime", "tier", "primary_region",
    )
    teams = refs["teams"].select("team_id", "team_name", F.col("domain").alias("team_domain"), "location")
    services = refs["services"].select(
        "app_id", "endpoint", "audience",
        F.col("criticality").alias("service_criticality"),
    )
    sla = refs["sla_contracts"].select("app_id", "sla_ms", "availability_target", "rto_minutes", "rpo_minutes")
    deps = refs["deployments"].select(
        "deployment_id",
        F.col("app_id").alias("deployment_app_id"),
        F.col("build_version").alias("deployment_build_version"),
        "deployed_at",
        F.col("strategy").alias("deployment_strategy"),
    )

    df = (
        valid
        .join(F.broadcast(apps), "app_id", "left")
        .join(F.broadcast(teams), "team_id", "left")
        .join(F.broadcast(services), ["app_id", "endpoint"], "left")
        .join(F.broadcast(sla), "app_id", "left")
        .join(F.broadcast(deps), "deployment_id", "left")
    )

    status = F.col("status_code")
    df = (
        df
        # Indicateurs dérivés
        .withColumn("is_server_error", status >= 500)
        .withColumn("is_client_error", status.between(400, 499))
        .withColumn("sla_breach_computed", F.col("response_time_ms") > F.col("sla_ms"))
        .withColumn(
            "latency_bucket",
            F.when(F.col("response_time_ms") <= F.col("sla_ms"), "within_sla")
            .when(F.col("response_time_ms") <= 2 * F.col("sla_ms"), "up_to_2x_sla")
            .otherwise("over_2x_sla"),
        )
        .withColumn("is_secondary_region", F.col("region") != F.col("primary_region"))
        # Warnings : ligne conservée mais signalée
        .withColumn(
            "warn_event_before_deploy",
            F.coalesce(F.col("event_timestamp") < F.col("deployed_at"), F.lit(False)),
        )
        .withColumn(
            "warn_error_code_mismatch",
            ((status >= 500) & F.col("error_code").isNull())
            | ((status < 400) & F.col("error_code").isNotNull())
            | (status.between(400, 499) & (F.col("error_code") == "HTTP_500")),
        )
        .withColumn(
            "warn_unknown_deployment",
            F.col("deployed_at").isNull() | (F.col("deployment_app_id") != F.col("app_id")),
        )
        .withColumn(
            "warn_sla_flag_mismatch",
            F.coalesce(F.col("is_sla_breach") != F.col("sla_breach_computed"), F.lit(False)),
        )
        # Traçabilité : d'où vient la ligne, où la retrouver
        .withColumn("hdfs_path", F.concat(F.lit(f"{base_path}/{HDFS_EVENTS_DIR}/event_date="), F.col("event_date")))
        .withColumn("hive_partition", F.concat(F.lit(f"{hive_db}.{HIVE_EVENTS_TABLE} / event_date='"), F.col("event_date"), F.lit("'")))
    )
    return df.select(*EVENT_COLUMNS)


EVENT_COLUMNS = [
    # identification et temps
    "event_id", "request_id", "trace_id", "session_id",
    "event_ts", "event_timestamp", "event_hour",
    # application et équipe
    "app_id", "app_name", "app_criticality", "runtime", "tier",
    "team_id", "team_name", "team_domain", "location",
    "service_name", "endpoint", "audience", "service_criticality",
    "environment", "region", "primary_region", "is_secondary_region",
    # technique
    "event_type", "severity", "host", "pod_name", "dependency",
    "deployment_id", "build_version", "deployed_at", "deployment_strategy",
    "user_type", "channel",
    # mesures
    "status_code", "response_time_ms", "bytes_in", "bytes_out", "retry_count",
    "error_code", "message",
    "is_server_error", "is_client_error",
    "sla_ms", "availability_target", "rto_minutes", "rpo_minutes",
    "is_sla_breach", "sla_breach_computed", "latency_bucket",
    # qualité
    "warn_event_before_deploy", "warn_error_code_mismatch",
    "warn_unknown_deployment", "warn_sla_flag_mismatch",
    # traçabilité
    "source_file", "hdfs_path", "hive_partition",
    # partition
    "event_date",
]
