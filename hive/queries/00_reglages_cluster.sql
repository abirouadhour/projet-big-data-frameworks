-- =============================================================================
-- Réglages de session Hive pour le cluster (chargés par scripts/05_hive_queries.sh
-- avec beeline -i quand HIVE_SETTINGS pointe sur ce fichier).
-- Seul le réglage lié aux fichiers CSV est conservé ; le mode local, la limite de
-- reducers et l'interdiction du map join sont propres au conteneur (2 Go de YARN).
-- =============================================================================
-- Les tables CSV (raw_*, ref_*) ont une ligne d'en-tête que CombineHiveInputFormat
-- compte comme une donnée ; HiveInputFormat respecte skip.header.line.count.
SET hive.input.format=org.apache.hadoop.hive.ql.io.HiveInputFormat;
SET hive.compute.query.using.stats=false;
