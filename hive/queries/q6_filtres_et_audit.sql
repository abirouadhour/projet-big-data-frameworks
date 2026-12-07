-- =============================================================================
-- Q6 - Filtrer par application ou par équipe malgré une partition par jour seule,
--      et contrôles d'audit interrogés directement dans Hive.
-- =============================================================================
-- Les tables CSV (raw_*, ref_*) ont une ligne d'en-tête : avec le format d'entrée par
-- défaut (CombineHiveInputFormat, qui regroupe les fichiers), Hive 4 en MapReduce la
-- compte comme une donnée (10 001 lignes au lieu de 10 000 par jour, vérifié). Le
-- format HiveInputFormat respecte skip.header.line.count : on le fixe pour la session.
SET hive.input.format=org.apache.hadoop.hive.ql.io.HiveInputFormat;
SET hive.compute.query.using.stats=false;
-- Docker : YARN n'a que 2 Go, chaque tâche map attend son conteneur (~4 s) et
-- HiveInputFormat crée une tâche par fichier : 375 s pour un simple comptage sur
-- 90 fichiers. Le mode local exécute le MapReduce hors YARN quand l'entrée est
-- petite (18 s). Sur le cluster, retirer ces 4 lignes : YARN parallélise les tâches.
SET hive.exec.mode.local.auto=true;
SET hive.exec.mode.local.auto.inputbytes.max=1000000000;
SET hive.exec.mode.local.auto.input.files.max=1000;
-- (le mode local exige au plus une tâche reduce)
SET hive.exec.reducers.max=1;
-- Jointure classique plutôt que « map join » : dans le conteneur, la tâche locale
-- qui construit la table de hachage du map join échoue et Hive se rabat sur un
-- job YARN (485 s pour Q1). Les tables jointes font quelques Ko : sans impact.
SET hive.auto.convert.join=false;
USE ${hivevar:db};

-- Une application sur une semaine : la partition limite la lecture à 7 fichiers,
-- puis le filtre app_id est poussé dans le lecteur Parquet (fichiers triés par
-- app_id : les statistiques min/max permettent de sauter les autres applications).
SELECT event_date, COUNT(*) AS evenements,
       SUM(IF(is_server_error, 1, 0)) AS erreurs_5xx,
       ROUND(AVG(response_time_ms))  AS temps_moyen_ms
FROM events_enriched
WHERE event_date BETWEEN '2026-01-12' AND '2026-01-18'
  AND app_id = 'payment-api'
GROUP BY event_date
ORDER BY event_date;

-- Une équipe sur la même semaine (team_id est une colonne des événements enrichis)
SELECT app_id, COUNT(*) AS evenements, SUM(IF(is_sla_breach, 1, 0)) AS depassements_sla
FROM events_enriched
WHERE event_date BETWEEN '2026-01-12' AND '2026-01-18'
  AND team_id = 'team_payments'
GROUP BY app_id;

-- Contrôle d'audit deployed_at > event_ts, recalculé dans Hive sur la zone RAW
-- (indépendant de Spark) : doit redonner 428 554 événements (47,6 %).
SELECT CONCAT(l.year, '-', l.month) AS mois,
       SUM(IF(d.deployed_at > CAST(REGEXP_REPLACE(l.event_ts, 'T', ' ') AS TIMESTAMP), 1, 0)) AS evts_avant_deploiement,
       COUNT(*) AS evts,
       ROUND(100 * SUM(IF(d.deployed_at > CAST(REGEXP_REPLACE(l.event_ts, 'T', ' ') AS TIMESTAMP), 1, 0)) / COUNT(*), 1) AS pct
FROM raw_application_logs l
LEFT JOIN ref_deployments d ON d.deployment_id = l.deployment_id
GROUP BY l.year, l.month
ORDER BY mois;

-- Même contrôle via le warning calculé par Spark (zone processed)
SELECT SUM(IF(warn_event_before_deploy, 1, 0)) AS warn_event_before_deploy,
       SUM(IF(warn_error_code_mismatch, 1, 0)) AS warn_error_code_mismatch,
       COUNT(*) AS evenements
FROM events_enriched;

-- Contrôles qualité : total par règle (rejets et warnings)
SELECT check_type, check_name, SUM(failed_count) AS lignes, ROUND(100 * SUM(failed_count) / SUM(valid_events), 2) AS pct
FROM audit_quality_daily
GROUP BY check_type, check_name
ORDER BY check_type, lignes DESC;

-- Historique des exécutions Spark (résumés JSON lus par JsonSerDe)
SELECT run_id, status, parameters.start_date, parameters.end_date,
       `input`.rows_read, quality.rows_rejected, results.incidents, duration_seconds
FROM audit_run_summary
ORDER BY run_id;

-- Lien vers le détail : un incident pointe vers sa partition d'événements
SELECT incident_id, severity, start_ts, duration_minutes, detection_rule, hive_partition, hdfs_path
FROM incidents
WHERE event_date = '2026-01-15'
ORDER BY start_ts;
