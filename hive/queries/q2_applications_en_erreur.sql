-- =============================================================================
-- Q2 - Applications les plus en erreur (période complète)
-- Lit les agrégats quotidiens (90 petits fichiers) plutôt que les 900 000 événements.
-- =============================================================================
-- Réglages de session : passés par scripts/05_hive_queries.sh (beeline -i), voir
-- hive/queries/00_reglages_docker.sql et 00_reglages_cluster.sql.
USE ${hivevar:db};

SELECT app_id, MAX(app_criticality) AS criticite,
       SUM(event_count)                                   AS evenements,
       SUM(server_error_count)                            AS erreurs_5xx,
       ROUND(SUM(server_error_count) / SUM(event_count), 4) AS taux_5xx,
       SUM(client_error_count)                            AS erreurs_4xx,
       ROUND(SUM(client_error_count) / SUM(event_count), 4) AS taux_4xx,
       ROUND(MIN(availability_pct), 2)                    AS dispo_min_pct,
       MAX(availability_target)                           AS objectif_dispo,
       SUM(IF(availability_met, 0, 1))                    AS jours_sous_objectif
FROM app_daily_metrics
GROUP BY app_id
ORDER BY taux_5xx DESC;

-- Codes d'erreur dominants des 3 applications les plus en erreur
SELECT e.app_id, e.error_code, COUNT(*) AS occurrences
FROM events_enriched e
JOIN (
  SELECT app_id FROM app_daily_metrics GROUP BY app_id
  ORDER BY SUM(server_error_count) / SUM(event_count) DESC LIMIT 3
) top3 ON top3.app_id = e.app_id
WHERE e.is_server_error
GROUP BY e.app_id, e.error_code
ORDER BY e.app_id, occurrences DESC;

-- Incidents par application et gravité
SELECT app_id, severity, COUNT(*) AS incidents, ROUND(AVG(duration_minutes), 1) AS duree_moy_min
FROM incidents
GROUP BY app_id, severity
ORDER BY incidents DESC;
