-- =============================================================================
-- Projet 08 - Hive : 05 - enregistrement des partitions présentes sur HDFS
-- MSCK REPAIR TABLE lit les dossiers cle=valeur sous LOCATION et ajoute au
-- métastore les partitions manquantes. À relancer après chaque exécution Spark
-- qui crée de nouveaux jours (rejouable : une partition connue n'est pas recréée).
-- =============================================================================
USE ${hivevar:db};

MSCK REPAIR TABLE raw_application_logs;
MSCK REPAIR TABLE events_enriched;
MSCK REPAIR TABLE app_daily_metrics;
MSCK REPAIR TABLE team_daily_metrics;
MSCK REPAIR TABLE incidents;
MSCK REPAIR TABLE audit_rejects;
MSCK REPAIR TABLE audit_quality_daily;

SHOW TABLES;
SHOW PARTITIONS raw_application_logs;
SHOW PARTITIONS events_enriched;
SHOW PARTITIONS incidents;
SHOW PARTITIONS audit_rejects;
