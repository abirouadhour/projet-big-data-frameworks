-- =============================================================================
-- Q2 - Applications les plus en erreur (période complète)
-- Lit les agrégats quotidiens (90 petits fichiers) plutôt que les 900 000 événements.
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
