-- =============================================================================
-- Réglages de session Hive pour le conteneur Docker (chargés par
-- scripts/05_hive_queries.sh avec beeline -i, avant chaque fichier q*.sql).
-- Sur le cluster : HIVE_SETTINGS=hive/queries/00_reglages_cluster.sql.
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
-- petite (18 s).
SET hive.exec.mode.local.auto=true;
SET hive.exec.mode.local.auto.inputbytes.max=1000000000;
SET hive.exec.mode.local.auto.input.files.max=1000;
-- (le mode local exige au plus une tâche reduce)
SET hive.exec.reducers.max=1;
-- Jointure classique plutôt que « map join » : dans le conteneur, la tâche locale
-- qui construit la table de hachage du map join échoue et Hive se rabat sur un
-- job YARN (485 s pour Q1). Les tables jointes font quelques Ko : sans impact.
SET hive.auto.convert.join=false;
