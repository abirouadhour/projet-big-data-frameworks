"""Indicateurs pour l'analyse technique (phase 5, projet 08).

Lit uniquement les sorties Spark de processed/ (jamais raw/) et affiche, section par
section, les chiffres repris dans docs/06_analyse.md. Lecture seule : aucune écriture HDFS.

Exemple :
  spark-submit --master yarn --py-files dora_pipeline.zip jobs/analysis_job.py \
      --base-path /user/hadoop/datalake
"""
import argparse
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def show(title, df, n=40):
    """Affiche une section titrée « ### » (repérée par 08_analyse.sh) et ses n premières lignes."""
    print(f"\n### {title}")
    df.show(n, truncate=False)


def main(argv=None):
    p = argparse.ArgumentParser(description="Indicateurs d'analyse - projet 08")
    p.add_argument("--base-path", required=True)
    args = p.parse_args(argv)
    base = args.base_path.rstrip("/")

    spark = SparkSession.builder.appName("p08-analyse").config(
        "spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    ev = spark.read.parquet(f"{base}/processed/events_enriched").cache()
    app = spark.read.parquet(f"{base}/processed/app_daily_metrics").cache()
    inc = spark.read.parquet(f"{base}/processed/incidents").cache()
    dora = spark.read.parquet(f"{base}/processed/dora_metrics")

    # A. Volume et complétude
    per_day = ev.groupBy("event_date").count()
    show("A1. Volume : total, jours, événements par jour (min / max)",
         per_day.agg(F.sum("count").alias("evenements"), F.count("*").alias("jours"),
                     F.min("count").alias("min_par_jour"), F.max("count").alias("max_par_jour")))
    show("A2. Part de chaque application (min / max sur les 12)",
         ev.groupBy("app_id").count()
         .agg(F.round(100 * F.min("count") / F.sum("count"), 2).alias("part_min_pct"),
              F.round(100 * F.max("count") / F.sum("count"), 2).alias("part_max_pct")))

    # B. Stabilité : dispersion des taux quotidiens et répétition des journées
    show("B1. Dispersion des indicateurs quotidiens par application (tous les couples application x jour)",
         app.agg(*[F.round(f(c), 4).alias(f"{n}_{c}")
                   for c in ("server_error_rate", "sla_breach_rate", "availability_pct")
                   for n, f in (("moy", F.avg), ("ecart_type", F.stddev), ("min", F.min), ("max", F.max))]),
         n=1)
    sig = F.concat_ws("|", "event_count", "server_error_count", "sla_breach_count", "p95_response_time_ms")
    day_sig = (app.withColumn("sig", sig)
               .groupBy("event_date").agg(F.sha1(F.concat_ws(";", F.array_sort(F.collect_list(
                   F.concat_ws("=", "app_id", "sig"))))).alias("day_sig")))
    show("B2. Journées identiques : nombre de profils quotidiens distincts sur la période",
         day_sig.agg(F.count("*").alias("jours"), F.countDistinct("day_sig").alias("profils_distincts")))
    show("B3. Exemple : jours qui partagent exactement le même profil (toutes applications confondues)",
         day_sig.groupBy("day_sig").agg(F.array_sort(F.collect_list("event_date")).alias("jours"),
                                        F.count("*").alias("n"))
         .orderBy(F.desc("n"), "jours").select("n", "jours"), n=40)

    # C. Disponibilité par rapport à l'objectif contractuel
    show("C. Disponibilité calculée (part sans 5xx) vs objectif, par criticité",
         app.groupBy("app_criticality", "availability_target")
         .agg(F.countDistinct("app_id").alias("apps"),
              F.round(F.avg("availability_pct"), 2).alias("dispo_moy_pct"),
              F.round(F.min("availability_pct"), 2).alias("dispo_min_pct"),
              F.round(F.max("availability_pct"), 2).alias("dispo_max_pct"),
              F.sum(F.col("availability_met").cast("int")).alias("jours_objectif_tenu"),
              F.count("*").alias("couples_app_jour"))
         .orderBy("availability_target", "app_criticality"))

    # D. Latence par classe de SLA
    show("D1. Latence par classe de SLA (moyenne des percentiles quotidiens)",
         app.groupBy("sla_ms")
         .agg(F.countDistinct("app_id").alias("apps"),
              F.round(F.avg("p50_response_time_ms")).alias("p50"),
              F.round(F.avg("p95_response_time_ms")).alias("p95"),
              F.round(F.avg("p99_response_time_ms")).alias("p99"),
              F.round(F.avg("p50_response_time_ms") / F.first("sla_ms"), 2).alias("p50_sur_sla"),
              F.round(F.avg("p95_response_time_ms") / F.first("sla_ms"), 2).alias("p95_sur_sla"),
              F.round(F.avg("sla_breach_rate"), 4).alias("taux_depassement"))
         .orderBy("sla_ms"))
    show("D2. Profil horaire (UTC) : volume, 5xx et dépassements SLA par heure de la journée",
         ev.groupBy(F.hour("event_timestamp").alias("heure"))
         .agg(F.count("*").alias("evenements"),
              F.round(F.avg(F.col("is_server_error").cast("int")), 4).alias("taux_5xx"),
              F.round(F.avg(F.col("is_sla_breach").cast("int")), 4).alias("taux_sla"))
         .orderBy("heure"), n=24)

    # E. Erreurs
    show("E1. Répartition des codes HTTP",
         ev.groupBy("status_code").count()
         .withColumn("pct", F.round(100 * F.col("count") / F.sum("count").over(Window.partitionBy()), 2))
         .orderBy("status_code"))
    show("E2. Codes d'erreur applicatifs selon la famille du statut HTTP",
         ev.withColumn("famille", F.when(F.col("is_server_error"), "5xx")
                       .when(F.col("is_client_error"), "4xx").otherwise("2xx/3xx"))
         .groupBy("famille", "error_code").count().orderBy("famille", F.desc("count")))
    show("E3. Région secondaire et relances : taux de 5xx et nombre moyen de relances",
         ev.groupBy("is_secondary_region")
         .agg(F.count("*").alias("evenements"),
              F.round(F.avg(F.col("is_server_error").cast("int")), 4).alias("taux_5xx"),
              F.round(F.avg(F.col("is_sla_breach").cast("int")), 4).alias("taux_sla"),
              F.round(F.avg("retry_count"), 3).alias("relances_moy")))
    show("E4. Relances selon le résultat de l'appel",
         ev.withColumn("famille", F.when(F.col("is_server_error"), "5xx")
                       .when(F.col("is_client_error"), "4xx").otherwise("2xx/3xx"))
         .groupBy("famille").agg(F.count("*").alias("evenements"),
                                 F.round(F.avg("retry_count"), 3).alias("relances_moy"),
                                 F.round(F.avg("response_time_ms")).alias("latence_moy_ms"))
         .orderBy("famille"))

    # F. Incidents
    show("F1. Incidents par règle de détection et par gravité",
         inc.groupBy("detection_rule").pivot("severity", ["P1", "P2", "P3", "P4"]).count()
         .na.fill(0).orderBy("detection_rule"))
    show("F2. Incidents par mois et durée (minutes)",
         inc.groupBy(F.date_format("start_ts", "yyyy-MM").alias("mois"))
         .agg(F.count("*").alias("incidents"),
              F.round(F.avg("duration_minutes"), 1).alias("duree_moy"),
              F.max("duration_minutes").alias("duree_max"),
              F.sum((F.col("window_count") > 1).cast("int")).alias("sur_plusieurs_heures"))
         .orderBy("mois"))
    show("F3. Incidents par heure de début (UTC)",
         inc.groupBy(F.hour("start_ts").alias("heure")).count().orderBy("heure"), n=24)
    show("F4. Taux observés dans les fenêtres en incident (rappel des seuils : 5xx >= 0,20 ; SLA >= 0,50)",
         inc.agg(F.round(F.avg("server_error_rate"), 4).alias("taux_5xx_moy"),
                 F.round(F.max("server_error_rate"), 4).alias("taux_5xx_max"),
                 F.round(F.avg("sla_breach_rate"), 4).alias("taux_sla_moy"),
                 F.round(F.max("sla_breach_rate"), 4).alias("taux_sla_max"),
                 F.round(F.avg("event_count"), 1).alias("evenements_moy")))
    show("F5. Code d'erreur dominant dans les incidents",
         inc.groupBy("top_error_code").count().orderBy(F.desc("count")))

    # G. DORA
    show("G. Indicateurs DORA par application (période traitée)",
         dora.select(*[c for c in dora.columns if c not in ("period_start", "period_end")])
         .orderBy("app_id"))

    # H. Audit : événements antérieurs à leur déploiement
    show("H. warn_event_before_deploy par mois",
         ev.groupBy(F.date_format("event_timestamp", "yyyy-MM").alias("mois"))
         .agg(F.count("*").alias("evenements"),
              F.sum(F.col("warn_event_before_deploy").cast("int")).alias("avant_deploiement"),
              F.sum(F.col("warn_error_code_mismatch").cast("int")).alias("code_incoherent"))
         .withColumn("pct_avant_deploiement",
                     F.round(100 * F.col("avant_deploiement") / F.col("evenements"), 1))
         .orderBy("mois"))
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
