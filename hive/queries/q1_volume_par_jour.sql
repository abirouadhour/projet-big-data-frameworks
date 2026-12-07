-- =============================================================================
-- Q1 - Volume par jour : brut (raw) / valide (processed) / rejeté (audit)
-- Prouve que rien n'est perdu entre les zones : brut = valides + rejets.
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
