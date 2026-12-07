-- =============================================================================
-- Q5 - Requête filtrée par partition vs non filtrée (EXPLAIN)
-- EXPLAIN DEPENDENCY liste les partitions que Hive va réellement lire :
-- avec un filtre sur la colonne de partition, une seule ; sans filtre, toutes.
-- Les mêmes requêtes sont ensuite exécutées pour comparer les temps.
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

-- (a) Zone raw, partitions year/month/day
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM raw_application_logs WHERE year = '2026' AND month = '01' AND day = '15';

EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM raw_application_logs WHERE event_date = '2026-01-15';

-- (b) Zone processed, partition event_date
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM events_enriched WHERE event_date = '2026-01-15';

EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM events_enriched;

-- (c) Plan d'exécution détaillé de la requête filtrée (volume lu dans Statistics)
EXPLAIN
SELECT app_id, COUNT(*) FROM events_enriched WHERE event_date = '2026-01-15' GROUP BY app_id;

EXPLAIN
SELECT app_id, COUNT(*) FROM events_enriched WHERE app_id = 'payment-api' GROUP BY app_id;

-- (d) Exécution réelle : mêmes résultats attendus, temps comparés dans la trace
SELECT COUNT(*) AS filtre_partition      FROM raw_application_logs WHERE year = '2026' AND month = '01' AND day = '15';
SELECT COUNT(*) AS filtre_colonne_normale FROM raw_application_logs WHERE event_date = '2026-01-15';
SELECT COUNT(*) AS filtre_partition      FROM events_enriched WHERE event_date = '2026-01-15';
SELECT COUNT(*) AS sans_filtre           FROM events_enriched;
