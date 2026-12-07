-- =============================================================================
-- Q3 - Dépassements SLA par application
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

SELECT a.app_id, MAX(a.sla_ms) AS sla_ms,
       SUM(a.sla_breach_count)                                AS depassements,
       ROUND(SUM(a.sla_breach_count) / SUM(a.event_count), 4) AS taux_depassement,
       ROUND(AVG(a.p95_response_time_ms))                     AS p95_moyen_ms,
       ROUND(AVG(a.p95_response_time_ms) / MAX(a.sla_ms), 1)  AS p95_sur_sla,
       MAX(a.p99_response_time_ms)                            AS p99_max_ms
FROM app_daily_metrics a
GROUP BY a.app_id
ORDER BY taux_depassement DESC;

-- Ampleur des dépassements (tranches calculées par Spark) sur janvier 2026
SELECT app_id,
       SUM(IF(latency_bucket = 'within_sla',   1, 0)) AS dans_sla,
       SUM(IF(latency_bucket = 'up_to_2x_sla', 1, 0)) AS jusqu_a_2x_sla,
       SUM(IF(latency_bucket = 'over_2x_sla',  1, 0)) AS plus_de_2x_sla
FROM events_enriched
WHERE event_date BETWEEN '2026-01-01' AND '2026-01-31'
GROUP BY app_id
ORDER BY plus_de_2x_sla DESC;

-- Jours les plus dégradés : taux de dépassement SLA quotidien le plus élevé
SELECT event_date, app_id, event_count, sla_breach_rate, p95_response_time_ms, sla_ms
FROM app_daily_metrics
ORDER BY sla_breach_rate DESC
LIMIT 10;
