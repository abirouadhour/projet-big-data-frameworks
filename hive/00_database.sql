-- =============================================================================
-- Projet 08 - Hive : 00 - base de données dédiée
-- Rejouable : IF NOT EXISTS. Variables (passées par scripts/04_create_hive.sh) :
--   db        nom de la base           (défaut : dora_p08)
--   base_path racine HDFS du Data Lake (défaut : /user/hadoop/datalake)
-- La base ne contient que des tables EXTERNES : supprimer une table ou la base
-- ne supprime jamais les fichiers HDFS du Data Lake.
-- =============================================================================
CREATE DATABASE IF NOT EXISTS ${hivevar:db}
COMMENT 'Projet 08 - fil rouge DORA : tables externes sur ${hivevar:base_path}'
WITH DBPROPERTIES ('projet' = 'p08-dora', 'datalake' = '${hivevar:base_path}');

DESCRIBE DATABASE EXTENDED ${hivevar:db};
