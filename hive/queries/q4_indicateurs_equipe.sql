-- =============================================================================
-- Q4 - Indicateurs par équipe : volume, erreurs, SLA, incidents, budget run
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
