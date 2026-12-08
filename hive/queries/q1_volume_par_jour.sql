-- =============================================================================
-- Q1 - Volume par jour : brut (raw) / valide (processed) / rejeté (audit)
-- Prouve que rien n'est perdu entre les zones : brut = valides + rejets.
-- =============================================================================
-- Réglages de session : passés par scripts/05_hive_queries.sh (beeline -i), voir
-- hive/queries/00_reglages_docker.sql et 00_reglages_cluster.sql.
USE ${hivevar:db};

SELECT p.event_date,
       r.raw_rows,
       p.valid_events,
       COALESCE(j.rejected_rows, 0)                              AS rejected_rows,
       r.raw_rows - p.valid_events - COALESCE(j.rejected_rows, 0) AS ecart,
       p.server_errors,
       p.sla_breaches,
       p.apps
FROM (
  SELECT event_date, COUNT(*) AS valid_events,
         SUM(IF(is_server_error, 1, 0)) AS server_errors,
         SUM(IF(is_sla_breach, 1, 0))   AS sla_breaches,
         COUNT(DISTINCT app_id)         AS apps
  FROM events_enriched
  GROUP BY event_date
) p
JOIN (
  SELECT CONCAT(year, '-', month, '-', day) AS event_date, COUNT(*) AS raw_rows
  FROM raw_application_logs
  GROUP BY year, month, day
) r ON r.event_date = p.event_date
LEFT JOIN (
  SELECT event_date, COUNT(*) AS rejected_rows FROM audit_rejects GROUP BY event_date
) j ON j.event_date = p.event_date
ORDER BY p.event_date;

-- Synthèse par mois
SELECT SUBSTR(event_date, 1, 7) AS mois, COUNT(DISTINCT event_date) AS jours,
       COUNT(*) AS evenements, ROUND(COUNT(*) / COUNT(DISTINCT event_date)) AS moyenne_par_jour
FROM events_enriched
GROUP BY SUBSTR(event_date, 1, 7)
ORDER BY mois;
