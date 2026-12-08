-- =============================================================================
-- Q6 - Filtrer par application ou par équipe malgré une partition par jour seule,
--      et contrôles d'audit interrogés directement dans Hive.
-- =============================================================================
-- Réglages de session : passés par scripts/05_hive_queries.sh (beeline -i), voir
-- hive/queries/00_reglages_docker.sql et 00_reglages_cluster.sql.
USE ${hivevar:db};

-- Une application sur une semaine : la partition limite la lecture à 7 fichiers,
-- puis le filtre app_id est poussé dans le lecteur Parquet (fichiers triés par
-- app_id : les statistiques min/max permettent de sauter les autres applications).
SELECT event_date, COUNT(*) AS evenements,
       SUM(IF(is_server_error, 1, 0)) AS erreurs_5xx,
       ROUND(AVG(response_time_ms))  AS temps_moyen_ms
FROM events_enriched
WHERE event_date BETWEEN '${hivevar:week_start}' AND '${hivevar:week_end}'
  AND app_id = '${hivevar:demo_app}'
GROUP BY event_date
ORDER BY event_date;

-- Une équipe sur la même semaine (team_id est une colonne des événements enrichis)
SELECT app_id, COUNT(*) AS evenements, SUM(IF(is_sla_breach, 1, 0)) AS depassements_sla
FROM events_enriched
WHERE event_date BETWEEN '${hivevar:week_start}' AND '${hivevar:week_end}'
  AND team_id = '${hivevar:demo_team}'
GROUP BY app_id;

-- Contrôle d'audit deployed_at > event_ts, recalculé dans Hive sur la zone RAW
-- (indépendant de Spark) : doit redonner le même total que le warning Spark
-- warn_event_before_deploy (428 554, soit 47,6 %, sur le jeu Docker).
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
WHERE event_date = '${hivevar:demo_date}'
ORDER BY start_ts;
