"""Point d'entrée spark-submit du pipeline DORA (projet 08).

Exemples :
  spark-submit --master yarn --deploy-mode client --py-files dora_pipeline.zip \
      jobs/dora_pipeline_job.py --base-path /user/hadoop/datalake --process-date 2026-01-15

  spark-submit ... jobs/dora_pipeline_job.py --base-path /user/hadoop/datalake \
      --start-date 2025-12-01 --end-date 2026-02-28

Sorties (sous --base-path) :
  processed/events_enriched/event_date=...     logs valides enrichis
  processed/app_daily_metrics/event_date=...   indicateurs par application et par jour
  processed/team_daily_metrics/event_date=...  indicateurs et budget par équipe et par jour
  processed/incidents/event_date=...           incidents détectés
  processed/dora_metrics/                      indicateurs DORA de la période traitée
  audit/rejects/event_date=...                 lignes rejetées avec leur raison
  audit/quality_daily/event_date=...           compteurs des contrôles qualité
  audit/run_summary/<run_id>.json              résumé d'exécution
"""
import argparse
import sys

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dora_pipeline import io
from dora_pipeline.audit import RunAudit
from dora_pipeline.incidents import build_dora_metrics, detect_incidents
from dora_pipeline.metrics import build_app_daily_metrics, build_team_daily_metrics
from dora_pipeline.quality import (
    REJECT_RULES,
    WARNING_COLUMNS,
    build_quality_daily,
    flag_rejects,
    split_valid_and_rejected,
)
from dora_pipeline.transforms import enrich_events

# Format colonne unique : les tables Hive (hive/03_processed.sql, 04_audit.sql) sont
# déclarées STORED AS PARQUET ; un autre format casserait le modèle Hive.
OUTPUT_FORMAT = "parquet"

def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Pipeline Spark DORA - projet 08")
    p.add_argument("--base-path", required=True, help="racine HDFS du Data Lake (ex. /user/hadoop/datalake)")
    p.add_argument("--process-date", help="une date YYYY-MM-DD")
    p.add_argument("--start-date", help="début de plage YYYY-MM-DD (inclus)")
    p.add_argument("--end-date", help="fin de plage YYYY-MM-DD (incluse)")
    p.add_argument("--hive-db", default="dora_p08",
                   help="base Hive citée dans la colonne hive_partition (même valeur que DB pour 04_create_hive.sh)")
    p.add_argument("--shuffle-partitions", type=int, default=8)
    p.add_argument("--incident-window-minutes", type=int, default=60)
    p.add_argument("--incident-min-events", type=int, default=20)
    p.add_argument("--incident-error-rate", type=float, default=0.20,
                   help="seuil du taux d'erreurs serveur (5xx) dans une fenêtre")
    p.add_argument("--incident-sla-rate", type=float, default=0.50,
                   help="seuil du taux de dépassement SLA dans une fenêtre")
    a = p.parse_args(argv)
    if a.process_date:
        a.start_date = a.end_date = a.process_date
    if not (a.start_date and a.end_date):
        p.error("donner --process-date ou --start-date et --end-date")
    a.base_path = a.base_path.rstrip("/")
    return a


def build_spark(args):
    return (
        SparkSession.builder
        .appName(f"p08-dora-pipeline {args.start_date}..{args.end_date}")
        .config("spark.sql.shuffle.partitions", args.shuffle_partitions)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )


def main(argv=None):
    args = parse_args(argv)
    spark = build_spark(args)
    spark.sparkContext.setLogLevel("WARN")
    base, fmt = args.base_path, OUTPUT_FORMAT
    params = {**vars(args), "output_format": OUTPUT_FORMAT}
    audit = RunAudit(spark, params)
    paths = {
        "events_enriched": f"{base}/processed/events_enriched",
        "app_daily_metrics": f"{base}/processed/app_daily_metrics",
        "team_daily_metrics": f"{base}/processed/team_daily_metrics",
        "incidents": f"{base}/processed/incidents",
        "dora_metrics": f"{base}/processed/dora_metrics",
        "rejects": f"{base}/audit/rejects",
        "quality_daily": f"{base}/audit/quality_daily",
    }
    summary_path = f"{base}/audit/run_summary/{audit.run_id}.json"

    try:
        # ------------------------------------------------------------ lecture
        with audit.step("read"):
            days = io.date_range(args.start_date, args.end_date)
            logs, found, missing = io.read_logs(spark, base, days)
            refs = io.read_references(spark, base)
            ref_rows = {name: df.count() for name, df in refs.items()}
        audit.set("input", "dates_requested", len(days))
        audit.set("input", "dates_found", len(found))
        audit.set("input", "dates_missing", missing)
        audit.set("input", "log_partitions_read", [io.partition_path(base, d) for d in (found[0], found[-1])])
        audit.set("input", "reference_rows", ref_rows)

        # ------------------------------------------------------------ qualité
        with audit.step("quality"):
            checked = flag_rejects(logs, refs["applications"]).persist(StorageLevel.MEMORY_AND_DISK)
            rows_read = checked.count()
            valid, rejected = split_valid_and_rejected(checked)
            by_reason = {r["reject_reason"]: r["count"] for r in rejected.groupBy("reject_reason").count().collect()}
        rejected_total = sum(by_reason.values())
        audit.set("input", "rows_read", rows_read)
        audit.set("quality", "rows_valid", rows_read - rejected_total)
        audit.set("quality", "rows_rejected", rejected_total)
        audit.set("quality", "rejected_by_reason", {r: by_reason.get(r, 0) for r in REJECT_RULES})

        # ------------------------------------------------------- enrichissement
        with audit.step("enrich"):
            events = enrich_events(valid, refs, base, args.hive_db).persist(StorageLevel.MEMORY_AND_DISK)
            w = events.agg(
                F.count("*").alias("rows"),
                *[F.sum(F.col(c).cast("int")).alias(c) for c in WARNING_COLUMNS],
            ).first().asDict()
        n_events = w.pop("rows")
        audit.set("quality", "warnings", {
            c: {"count": w[c], "pct": round(100.0 * w[c] / n_events, 2) if n_events else 0.0}
            for c in WARNING_COLUMNS
        })

        # ------------------------------------------------------------ écritures
        with audit.step("write_events"):
            io.write_partitioned(events, paths["events_enriched"], fmt, found, sort_cols=("app_id", "event_timestamp"))
        with audit.step("write_rejects"):
            # Toujours appelé, même sans rejet : supprime les rejets d'une exécution
            # précédente des mêmes jours (rejeu exact).
            io.write_partitioned(rejected, paths["rejects"], fmt, found, sort_cols=("reject_reason",))

        with audit.step("metrics"):
            app_m = build_app_daily_metrics(events)
            team_m = build_team_daily_metrics(events, refs["team_budgets"])
            io.write_partitioned(app_m, paths["app_daily_metrics"], fmt, found, sort_cols=("app_id",))
            io.write_partitioned(team_m, paths["team_daily_metrics"], fmt, found, sort_cols=("team_id",))

        with audit.step("incidents"):
            incidents = detect_incidents(
                events, args.incident_window_minutes, args.incident_min_events,
                args.incident_error_rate, args.incident_sla_rate, base, args.hive_db,
            ).persist(StorageLevel.MEMORY_AND_DISK)
            n_inc = incidents.count()
            # Toujours appelé, même sans incident (même raison que pour les rejets).
            io.write_partitioned(incidents, paths["incidents"], fmt, found, sort_cols=("app_id", "start_ts"))
            by_sev = {r["severity"]: r["count"] for r in incidents.groupBy("severity").count().collect()}
            dora = build_dora_metrics(refs["deployments"], incidents, refs["applications"],
                                      args.start_date, args.end_date)
            io.write_single(dora, paths["dora_metrics"], fmt)

        with audit.step("quality_daily"):
            q = build_quality_daily(events, rejected, audit.run_id)
            io.write_partitioned(q, paths["quality_daily"], fmt, found, sort_cols=("app_id", "check_type"))

        # ------------------------------------------------------- bilan chiffré
        with audit.step("collect_stats"):
            totals = events.agg(
                F.sum(F.col("is_server_error").cast("int")).alias("server_errors"),
                F.sum(F.col("is_sla_breach").cast("int")).alias("sla_breaches"),
            ).first()
            written = set(found)
            audit.output("events_enriched", paths["events_enriched"],
                         io.hdfs_partition_stats(spark, paths["events_enriched"], written), n_events)
            audit.output("rejects", paths["rejects"],
                         io.hdfs_partition_stats(spark, paths["rejects"], written), rejected_total)
            for name in ("app_daily_metrics", "team_daily_metrics", "quality_daily"):
                audit.output(name, paths[name], io.hdfs_partition_stats(spark, paths[name], written), None)
            audit.output("incidents", paths["incidents"],
                         io.hdfs_partition_stats(spark, paths["incidents"], written), n_inc)
            audit.output("dora_metrics", paths["dora_metrics"], io.hdfs_dir_stats(spark, paths["dora_metrics"]), None)
        audit.set("results", "server_error_rate", round(totals["server_errors"] / n_events, 4) if n_events else None)
        audit.set("results", "sla_breach_rate", round(totals["sla_breaches"] / n_events, 4) if n_events else None)
        audit.set("results", "incidents", n_inc)
        audit.set("results", "incidents_by_severity", dict(sorted(by_sev.items())))

        audit.finish("SUCCESS")
    except Exception as exc:  # le résumé est écrit même en cas d'échec
        audit.finish("FAILED", exc)
        io.hdfs_write_text(spark, summary_path, audit.to_json())
        print(audit.to_json(pretty=True))
        spark.stop()
        raise

    io.hdfs_write_text(spark, summary_path, audit.to_json())
    print("=== RUN SUMMARY ===")
    print(audit.to_json(pretty=True))
    print(f"=== résumé écrit dans {summary_path} ===")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
