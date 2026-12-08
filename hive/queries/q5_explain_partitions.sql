-- =============================================================================
-- Q5 - Requête filtrée par partition vs non filtrée (EXPLAIN)
-- EXPLAIN DEPENDENCY liste les partitions que Hive va réellement lire :
-- avec un filtre sur la colonne de partition, une seule ; sans filtre, toutes.
-- Les mêmes requêtes sont ensuite exécutées pour comparer les temps.
-- Jour et application de démonstration : variables demo_* de scripts/05_hive_queries.sh.
-- =============================================================================
-- Réglages de session : passés par scripts/05_hive_queries.sh (beeline -i), voir
-- hive/queries/00_reglages_docker.sql et 00_reglages_cluster.sql.
USE ${hivevar:db};

-- (a) Zone raw, partitions year/month/day
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM raw_application_logs WHERE year = '${hivevar:demo_year}' AND month = '${hivevar:demo_month}' AND day = '${hivevar:demo_day}';

EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM raw_application_logs WHERE event_date = '${hivevar:demo_date}';

-- (b) Zone processed, partition event_date
EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM events_enriched WHERE event_date = '${hivevar:demo_date}';

EXPLAIN DEPENDENCY
SELECT COUNT(*) FROM events_enriched;

-- (c) Plan d'exécution détaillé de la requête filtrée (volume lu dans Statistics)
EXPLAIN
SELECT app_id, COUNT(*) FROM events_enriched WHERE event_date = '${hivevar:demo_date}' GROUP BY app_id;

EXPLAIN
SELECT app_id, COUNT(*) FROM events_enriched WHERE app_id = '${hivevar:demo_app}' GROUP BY app_id;

-- (d) Exécution réelle : mêmes résultats attendus, temps comparés dans la trace
SELECT COUNT(*) AS filtre_partition      FROM raw_application_logs WHERE year = '${hivevar:demo_year}' AND month = '${hivevar:demo_month}' AND day = '${hivevar:demo_day}';
SELECT COUNT(*) AS filtre_colonne_normale FROM raw_application_logs WHERE event_date = '${hivevar:demo_date}';
SELECT COUNT(*) AS filtre_partition      FROM events_enriched WHERE event_date = '${hivevar:demo_date}';
SELECT COUNT(*) AS sans_filtre           FROM events_enriched;
