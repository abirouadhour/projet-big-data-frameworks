-- =============================================================================
-- Projet 08 - Hive : 05 - enregistrement des partitions présentes sur HDFS
-- MSCK REPAIR TABLE ... SYNC PARTITIONS lit les dossiers cle=valeur sous LOCATION :
-- il ajoute au métastore les partitions nouvelles ET retire celles dont le dossier a
-- disparu (jour relancé sans rejet ni incident). Sans SYNC, Hive ne fait qu'ajouter.
-- À relancer après chaque exécution Spark (rejouable : une partition connue n'est
-- pas recréée).
-- =============================================================================
USE ${hivevar:db};

MSCK REPAIR TABLE raw_application_logs SYNC PARTITIONS;
MSCK REPAIR TABLE events_enriched SYNC PARTITIONS;
MSCK REPAIR TABLE app_daily_metrics SYNC PARTITIONS;
MSCK REPAIR TABLE team_daily_metrics SYNC PARTITIONS;
MSCK REPAIR TABLE incidents SYNC PARTITIONS;
MSCK REPAIR TABLE audit_rejects SYNC PARTITIONS;
MSCK REPAIR TABLE audit_quality_daily SYNC PARTITIONS;

SHOW TABLES;
SHOW PARTITIONS raw_application_logs;
SHOW PARTITIONS events_enriched;
SHOW PARTITIONS incidents;
SHOW PARTITIONS audit_rejects;
