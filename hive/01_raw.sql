-- =============================================================================
-- Projet 08 - Hive : 01 - zone raw (logs bruts, CSV, lecture seule)
-- Table EXTERNE posée sur les fichiers tels qu'ils ont été chargés : aucune copie,
-- aucune écriture dans raw/. Partitions year/month/day = dossiers HDFS du sujet.
-- Rejouable : DROP TABLE IF EXISTS sur une table externe ne supprime que la
-- définition (métadonnées), jamais les fichiers.
-- =============================================================================
USE ${hivevar:db};

DROP TABLE IF EXISTS raw_application_logs;
CREATE EXTERNAL TABLE raw_application_logs (
  event_id          STRING,
  event_ts          STRING  COMMENT 'texte brut yyyy-MM-ddTHH:mm:ss (typé et contrôlé par Spark)',
  event_date        STRING,
  event_hour        INT,
  app_id            STRING,
  team_id           STRING,
  service_name      STRING,
  environment       STRING,
  region            STRING,
  endpoint          STRING,
  event_type        STRING,
  severity          STRING,
  status_code       INT,
  response_time_ms  INT,
  bytes_in          BIGINT,
  bytes_out         BIGINT,
  request_id        STRING,
  trace_id          STRING,
  session_id        STRING,
  user_type         STRING,
  channel           STRING,
  dependency        STRING,
  deployment_id     STRING,
  build_version     STRING,
  host              STRING,
  pod_name          STRING,
  retry_count       INT,
  error_code        STRING,
  is_sla_breach     BOOLEAN,
  message           STRING
)
COMMENT 'Logs applicatifs bruts (CSV fourni), 1 fichier par jour'
PARTITIONED BY (year STRING, month STRING, day STRING)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '')
STORED AS TEXTFILE
LOCATION '${hivevar:base_path}/raw/application_logs'
TBLPROPERTIES ('skip.header.line.count' = '1');
