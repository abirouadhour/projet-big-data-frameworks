"""Export Spark -> fichiers TSV pour le chargement HBase par ImportTsv (projet 08).

HBase ne reçoit pas une copie complète : seulement
  - incidents      : tous les incidents détectés (quelques centaines de lignes) ;
  - app_events     : colonnes utiles des événements des N derniers jours (7 par défaut) ;
  - request_index  : un pointeur par request_id des mêmes N jours.

Chaque fichier TSV a la RowKey en première colonne, puis les colonnes de la
famille ``d`` dans l'ordre de ``HBASE_COLUMNS`` (repris par scripts/06_load_hbase.sh).
Les valeurs absentes sont écrites vides (ImportTsv les ignore avec
importtsv.skip.empty.columns=true). Sortie : <base>/processed/hbase_export/<table>/,
jamais sous raw/.

Exemple :
  spark-submit --master yarn --py-files dora_pipeline.zip jobs/hbase_export_job.py \
      --base-path /user/hadoop/datalake --days 7
"""
import argparse
import sys
from datetime import date, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dora_pipeline import io

# Colonnes de la famille d, dans l'ordre du fichier TSV (après la RowKey).
HBASE_COLUMNS = {
    "incidents": [
        "app_id", "severity", "start_ts", "end_ts", "duration_minutes", "detection_rule",
        "event_count", "server_error_rate", "sla_breach_rate", "top_error_code",
        "deployment_id", "thresholds", "hdfs_path", "hive_partition",
    ],
    "app_events": [
        "event_id", "event_ts", "status_code", "severity", "endpoint", "response_time_ms",
        "sla_ms", "sla_breach", "error_code", "deployment_id", "request_id",
        "hdfs_path", "hive_partition",
    ],
    "request_index": [
        # index léger : pointeur vers app_events + jour + lien HDFS, aucune colonne de l'événement
        "app_events_key", "event_date", "hdfs_path",
    ],
}

TS_FMT = "yyyy-MM-dd HH:mm:ss"


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Export TSV pour HBase - projet 08")
    p.add_argument("--base-path", required=True)
    p.add_argument("--days", type=int, default=7, help="fenêtre d'événements chargée dans HBase")
    p.add_argument("--end-date", help="dernier jour de la fenêtre (défaut : dernière partition d'events_enriched)")
    a = p.parse_args(argv)
    a.base_path = a.base_path.rstrip("/")
    return a


def to_tsv(df, key_col, cols):
    """Une colonne texte : RowKey puis colonnes, séparées par des tabulations."""
    parts = [F.col(key_col).cast("string")] + [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in cols]
    return df.select(F.concat_ws("\t", *parts).alias("value"))


def main(argv=None):
    args = parse_args(argv)
    spark = SparkSession.builder.appName("p08-hbase-export").config(
        "spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    base = args.base_path
    events_dir = f"{base}/processed/events_enriched"
    out_root = f"{base}/processed/hbase_export"
    io.assert_not_raw(out_root)

    # Fenêtre : les N derniers jours présents dans events_enriched.
    days_available = sorted(io.hdfs_partition_stats(spark, events_dir).keys())
    if not days_available:
        raise FileNotFoundError(f"Aucune partition dans {events_dir} : lancer d'abord le pipeline Spark")
    end = args.end_date or days_available[-1].split("=", 1)[1]
    start = (date.fromisoformat(end) - timedelta(days=args.days - 1)).isoformat()
    window = [d for d in io.date_range(start, end) if f"event_date={d}" in days_available]
    print(f"=== fenêtre HBase : {start} -> {end} ({len(window)} partitions) ===")

    events = (
        spark.read.option("basePath", events_dir)
        .parquet(*[f"{events_dir}/event_date={d}" for d in window])
    )
    # RowKey app_events : app_id # (99999999999999 - yyyyMMddHHmmss) # event_id
    rev_ts = F.lpad(
        (F.lit(99999999999999) - F.date_format("event_timestamp", "yyyyMMddHHmmss").cast("long")).cast("string"),
        14, "0")
    app_events = (
        events
        .withColumn("rowkey", F.concat_ws("#", "app_id", rev_ts, "event_id"))
        .withColumn("event_ts", F.date_format("event_timestamp", TS_FMT))
        .withColumn("sla_breach", F.col("is_sla_breach").cast("string"))
        .cache()
    )
    request_index = (
        app_events
        .withColumn("app_events_key", F.col("rowkey"))
        .withColumn("rowkey", F.reverse("request_id"))
    )
    incidents = (
        spark.read.parquet(f"{base}/processed/incidents")
        .withColumn("start_ts", F.date_format("start_ts", TS_FMT))
        .withColumn("end_ts", F.date_format("end_ts", TS_FMT))
        .withColumn("rowkey", F.col("incident_id"))
    )

    counts = {}
    for name, df in (("incidents", incidents), ("app_events", app_events), ("request_index", request_index)):
        path = f"{out_root}/{name}"
        to_tsv(df, "rowkey", HBASE_COLUMNS[name]).coalesce(1).write.mode("overwrite").text(path)
        counts[name] = df.count()
        print(f"{name}: {counts[name]} lignes -> {path}")

    dup = request_index.groupBy("rowkey").count().filter("count > 1").count()
    print(f"=== contrôle : {dup} request_id en double dans la fenêtre ===")
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
