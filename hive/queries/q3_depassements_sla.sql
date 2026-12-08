-- =============================================================================
-- Q3 - Dépassements SLA par application
-- =============================================================================
-- Réglages de session : passés par scripts/05_hive_queries.sh (beeline -i), voir
-- hive/queries/00_reglages_docker.sql et 00_reglages_cluster.sql.
USE ${hivevar:db};

SELECT a.app_id, MAX(a.sla_ms) AS sla_ms,
       SUM(a.sla_breach_count)                                AS depassements,
       ROUND(SUM(a.sla_breach_count) / SUM(a.event_count), 4) AS taux_depassement,
       ROUND(AVG(a.p95_response_time_ms))                     AS p95_moyen_ms,
       ROUND(AVG(a.p95_response_time_ms) / MAX(a.sla_ms), 1)  AS p95_sur_sla,
       MAX(a.p99_response_time_ms)                            AS p99_max_ms
FROM app_daily_metrics a
GROUP BY a.app_id
ORDER BY taux_depassement DESC;

-- Ampleur des dépassements (tranches calculées par Spark) sur le mois de démonstration
-- (${hivevar:month_start} .. ${hivevar:month_end}, fixés par scripts/05_hive_queries.sh)
SELECT app_id,
       SUM(IF(latency_bucket = 'within_sla',   1, 0)) AS dans_sla,
       SUM(IF(latency_bucket = 'up_to_2x_sla', 1, 0)) AS jusqu_a_2x_sla,
       SUM(IF(latency_bucket = 'over_2x_sla',  1, 0)) AS plus_de_2x_sla
FROM events_enriched
WHERE event_date BETWEEN '${hivevar:month_start}' AND '${hivevar:month_end}'
GROUP BY app_id
ORDER BY plus_de_2x_sla DESC;

-- Jours les plus dégradés : taux de dépassement SLA quotidien le plus élevé
SELECT event_date, app_id, event_count, sla_breach_rate, p95_response_time_ms, sla_ms
FROM app_daily_metrics
ORDER BY sla_breach_rate DESC
LIMIT 10;
