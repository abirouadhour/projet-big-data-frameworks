"""Indicateurs opérationnels quotidiens par application et par équipe."""
from pyspark.sql import functions as F


def _rate(num, den):
    return F.round(F.col(num) / F.col(den), 4)


def build_app_daily_metrics(events):
    m = (
        events
        .groupBy(
            "event_date", "app_id", "app_name", "app_criticality", "team_id",
            "sla_ms", "availability_target",
        )
        .agg(
            F.count("*").alias("event_count"),
            F.sum(F.col("is_server_error").cast("int")).alias("server_error_count"),
            F.sum(F.col("is_client_error").cast("int")).alias("client_error_count"),
            F.sum(F.col("is_sla_breach").cast("int")).alias("sla_breach_count"),
            F.round(F.avg("response_time_ms"), 1).alias("avg_response_time_ms"),
            F.percentile_approx("response_time_ms", 0.50).alias("p50_response_time_ms"),
            F.percentile_approx("response_time_ms", 0.95).alias("p95_response_time_ms"),
            F.percentile_approx("response_time_ms", 0.99).alias("p99_response_time_ms"),
            F.max("response_time_ms").alias("max_response_time_ms"),
            F.sum("bytes_in").alias("bytes_in"),
            F.sum("bytes_out").alias("bytes_out"),
            F.sum("retry_count").alias("retry_count"),
            F.countDistinct("deployment_id").alias("deployments_seen"),
            F.sum(F.col("warn_event_before_deploy").cast("int")).alias("events_before_deploy"),
        )
        .withColumn("server_error_rate", _rate("server_error_count", "event_count"))
        .withColumn("client_error_rate", _rate("client_error_count", "event_count"))
        .withColumn("sla_breach_rate", _rate("sla_breach_count", "event_count"))
        # Disponibilité : part des événements sans erreur serveur, comparée à l'objectif contractuel.
        .withColumn(
            "availability_pct",
            F.round(100.0 * (1 - F.col("server_error_count") / F.col("event_count")), 3),
        )
        .withColumn("availability_met", F.col("availability_pct") >= F.col("availability_target"))
    )
    return m


def build_team_daily_metrics(events, team_budgets):
    budgets = team_budgets.select(
        "team_id", "budget_year", "currency", "annual_budget", "run_budget",
        "cloud_budget", "run_budget_ratio",
    )
    return (
        events
        .groupBy("event_date", "team_id", "team_name", "team_domain")
        .agg(
            F.count("*").alias("event_count"),
            F.countDistinct("app_id").alias("app_count"),
            F.sum(F.col("is_server_error").cast("int")).alias("server_error_count"),
            F.sum(F.col("is_client_error").cast("int")).alias("client_error_count"),
            F.sum(F.col("is_sla_breach").cast("int")).alias("sla_breach_count"),
            F.round(F.avg("response_time_ms"), 1).alias("avg_response_time_ms"),
            F.percentile_approx("response_time_ms", 0.95).alias("p95_response_time_ms"),
        )
        .withColumn("server_error_rate", _rate("server_error_count", "event_count"))
        .withColumn("sla_breach_rate", _rate("sla_breach_count", "event_count"))
        # Budget 2026 : seul exercice fourni, appliqué à toute la période (limite documentée).
        .join(F.broadcast(budgets), "team_id", "left")
        .withColumn("daily_run_budget", F.round(F.col("run_budget") / 365.0, 2))
        .withColumn(
            "run_cost_per_1k_events",
            F.round(F.col("daily_run_budget") / (F.col("event_count") / 1000.0), 2),
        )
    )
