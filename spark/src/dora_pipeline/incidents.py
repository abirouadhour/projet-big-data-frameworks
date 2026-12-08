"""Détection d'incidents et indicateurs DORA.

Incident : pour une application, une ou plusieurs fenêtres de temps consécutives
(par défaut 1 heure) où le taux d'erreurs serveur (5xx) OU le taux de
dépassement SLA dépasse un seuil, avec un minimum d'événements dans la fenêtre
pour éviter les faux positifs sur des fenêtres presque vides.
Les fenêtres anormales consécutives sont fusionnées (« gaps and islands ») :
la durée de l'incident sert au calcul du MTTR.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

from dora_pipeline.transforms import HDFS_EVENTS_DIR, HIVE_EVENTS_TABLE

SEVERITY_BY_CRITICALITY = {"critical": "P1", "high": "P2", "medium": "P3", "low": "P4"}


def detect_incidents(events, window_minutes, min_events, error_rate_threshold, sla_rate_threshold,
                     base_path, hive_db):
    win = F.window("event_timestamp", f"{window_minutes} minutes")
    windows = (
        events
        .groupBy("app_id", "app_name", "app_criticality", "team_id", win.alias("w"))
        .agg(
            F.count("*").alias("event_count"),
            F.sum(F.col("is_server_error").cast("int")).alias("server_error_count"),
            F.sum(F.col("is_sla_breach").cast("int")).alias("sla_breach_count"),
            F.max("response_time_ms").alias("max_response_time_ms"),
            F.percentile_approx("response_time_ms", 0.95).alias("p95_response_time_ms"),
            F.mode("error_code").alias("top_error_code"),
            F.mode("deployment_id").alias("top_deployment_id"),
        )
        .withColumn("window_start", F.col("w.start"))
        .withColumn("window_end", F.col("w.end"))
        .drop("w")
        .withColumn("server_error_rate", F.col("server_error_count") / F.col("event_count"))
        .withColumn("sla_breach_rate", F.col("sla_breach_count") / F.col("event_count"))
        .withColumn(
            "rule",
            F.when(
                (F.col("server_error_rate") >= error_rate_threshold)
                & (F.col("sla_breach_rate") >= sla_rate_threshold),
                "server_errors_and_sla",
            )
            .when(F.col("server_error_rate") >= error_rate_threshold, "server_errors")
            .when(F.col("sla_breach_rate") >= sla_rate_threshold, "sla_breaches"),
        )
        .filter((F.col("event_count") >= min_events) & F.col("rule").isNotNull())
    )

    # Fusion des fenêtres consécutives d'une même application.
    w_app = Window.partitionBy("app_id").orderBy("window_start")
    islands = (
        windows
        .withColumn("prev_end", F.lag("window_end").over(w_app))
        .withColumn("is_new", F.when(F.col("prev_end") == F.col("window_start"), 0).otherwise(1))
        .withColumn("island", F.sum("is_new").over(w_app.rowsBetween(Window.unboundedPreceding, 0)))
    )

    sev_map = F.create_map(*[x for kv in SEVERITY_BY_CRITICALITY.items() for x in map(F.lit, kv)])
    incidents = (
        islands
        .groupBy("app_id", "app_name", "app_criticality", "team_id", "island")
        .agg(
            F.min("window_start").alias("start_ts"),
            F.max("window_end").alias("end_ts"),
            F.count("*").alias("window_count"),
            F.sum("event_count").alias("event_count"),
            F.sum("server_error_count").alias("server_error_count"),
            F.sum("sla_breach_count").alias("sla_breach_count"),
            F.max("max_response_time_ms").alias("max_response_time_ms"),
            F.max("p95_response_time_ms").alias("worst_p95_response_time_ms"),
            F.mode("top_error_code").alias("top_error_code"),
            F.mode("top_deployment_id").alias("deployment_id"),
            F.array_sort(F.collect_set("rule")).alias("rules"),
        )
        .drop("island")
        .withColumn("incident_id", F.concat_ws("#", "app_id", F.date_format("start_ts", "yyyyMMddHHmm")))
        .withColumn("duration_minutes", ((F.unix_timestamp("end_ts") - F.unix_timestamp("start_ts")) / 60).cast("int"))
        .withColumn("server_error_rate", F.round(F.col("server_error_count") / F.col("event_count"), 4))
        .withColumn("sla_breach_rate", F.round(F.col("sla_breach_count") / F.col("event_count"), 4))
        .withColumn("detection_rule", F.concat_ws("+", "rules"))
        .drop("rules")
        .withColumn("severity", F.coalesce(sev_map[F.col("app_criticality")], F.lit("P4")))
        .withColumn("event_date", F.date_format("start_ts", "yyyy-MM-dd"))
        .withColumn("hdfs_path", F.concat(F.lit(f"{base_path}/{HDFS_EVENTS_DIR}/event_date="), F.col("event_date")))
        .withColumn("hive_partition", F.concat(F.lit(f"{hive_db}.{HIVE_EVENTS_TABLE} / event_date='"), F.col("event_date"), F.lit("'")))
        .withColumn(
            "thresholds",
            F.lit(
                f"window={window_minutes}min;min_events={min_events};"
                f"server_error_rate>={error_rate_threshold};sla_breach_rate>={sla_rate_threshold}"
            ),
        )
    )
    return incidents.select(
        "incident_id", "app_id", "app_name", "app_criticality", "team_id", "severity",
        "start_ts", "end_ts", "duration_minutes", "window_count", "event_count",
        "server_error_count", "sla_breach_count", "server_error_rate", "sla_breach_rate",
        "max_response_time_ms", "worst_p95_response_time_ms", "top_error_code", "deployment_id",
        "detection_rule", "thresholds", "hdfs_path", "hive_partition", "event_date",
    )


def build_dora_metrics(deployments, incidents, applications, period_start, period_end, failure_window_hours=24):
    """Indicateurs DORA par application sur la période traitée.

    - deployment_frequency_per_week : déploiements de la période / nombre de semaines ;
    - change_failure_rate : part des déploiements suivis d'un incident dans les 24 h ;
    - mttr_minutes : durée moyenne des incidents (temps de rétablissement) ;
    - lead time : non calculable (pas de date de commit dans les données).
    """
    days = (F.to_date(F.lit(period_end)).cast("timestamp").cast("long")
            - F.to_date(F.lit(period_start)).cast("timestamp").cast("long")) / 86400 + 1

    deps = deployments.filter(
        (F.to_date("deployed_at") >= F.lit(period_start)) & (F.to_date("deployed_at") <= F.lit(period_end))
    )
    inc = incidents.select(F.col("app_id").alias("i_app"), F.col("start_ts").alias("i_start"))
    failed = (
        deps.join(
            inc,
            (deps.app_id == inc.i_app)
            & (inc.i_start >= deps.deployed_at)
            & (inc.i_start < deps.deployed_at + F.expr(f"INTERVAL {failure_window_hours} HOURS")),
            "left",
        )
        .groupBy("deployment_id", "app_id")
        .agg((F.count("i_start") > 0).alias("is_failed"))
    )
    dep_stats = failed.groupBy("app_id").agg(
        F.count("*").alias("deployment_count"),
        F.sum(F.col("is_failed").cast("int")).alias("failed_deployment_count"),
    )
    inc_stats = incidents.groupBy("app_id").agg(
        F.count("*").alias("incident_count"),
        F.round(F.avg("duration_minutes"), 1).alias("mttr_minutes"),
    )
    return (
        applications.select("app_id", "app_name", "team_id", "criticality")
        .join(dep_stats, "app_id", "left")
        .join(inc_stats, "app_id", "left")
        .fillna(0, ["deployment_count", "failed_deployment_count", "incident_count"])
        .withColumn("period_start", F.lit(period_start))
        .withColumn("period_end", F.lit(period_end))
        .withColumn("period_days", days.cast("int"))
        .withColumn("deployment_frequency_per_week", F.round(F.col("deployment_count") / (F.col("period_days") / 7.0), 3))
        .withColumn(
            "change_failure_rate",
            F.round(F.when(F.col("deployment_count") > 0, F.col("failed_deployment_count") / F.col("deployment_count")), 3),
        )
    )
