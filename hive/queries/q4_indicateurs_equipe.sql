-- =============================================================================
-- Q4 - Indicateurs par équipe : volume, erreurs, SLA, incidents, budget run
-- =============================================================================
-- Réglages de session : passés par scripts/05_hive_queries.sh (beeline -i), voir
-- hive/queries/00_reglages_docker.sql et 00_reglages_cluster.sql.
USE ${hivevar:db};

SELECT t.team_id, MAX(t.team_name) AS equipe, MAX(t.team_domain) AS domaine,
       MAX(t.app_count)                                       AS applications,
       SUM(t.event_count)                                     AS evenements,
       ROUND(SUM(t.server_error_count) / SUM(t.event_count), 4) AS taux_5xx,
       ROUND(SUM(t.sla_breach_count) / SUM(t.event_count), 4)   AS taux_depassement_sla,
       MAX(i.incidents)                                       AS incidents,
       MAX(i.incidents_p1_p2)                                 AS incidents_p1_p2,
       MAX(t.run_budget)                                      AS budget_run_annuel,
       ROUND(SUM(t.daily_run_budget))                         AS budget_run_periode,
       ROUND(SUM(t.daily_run_budget) / (SUM(t.event_count) / 1000), 2) AS cout_run_pour_1000_evts,
       ROUND(SUM(t.daily_run_budget) / MAX(i.incidents))      AS budget_run_par_incident
FROM team_daily_metrics t
LEFT JOIN (
  SELECT team_id, COUNT(*) AS incidents,
         SUM(IF(severity IN ('P1', 'P2'), 1, 0)) AS incidents_p1_p2
  FROM incidents GROUP BY team_id
) i ON i.team_id = t.team_id
GROUP BY t.team_id
ORDER BY taux_5xx DESC;

-- DORA par équipe (fréquence de déploiement, taux d'échec des changements, MTTR)
SELECT d.team_id, COUNT(*) AS applications,
       SUM(d.deployment_count)                                     AS deploiements,
       ROUND(SUM(d.deployment_count) / MAX(d.period_days) * 7, 2)  AS deploiements_par_semaine,
       ROUND(SUM(d.failed_deployment_count) / SUM(d.deployment_count), 3) AS taux_echec_changements,
       ROUND(SUM(d.mttr_minutes * d.incident_count) / SUM(d.incident_count), 1) AS mttr_minutes
FROM dora_metrics d
GROUP BY d.team_id
ORDER BY taux_echec_changements DESC;
