-- =============================================================================
-- Projet 08 - Hive : 04 - zone audit (rejets, contrôles qualité, résumés d'exécution)
-- Rejouable (DROP + CREATE de tables externes). Si aucune ligne n'a jamais été
-- rejetée, le dossier audit/rejects n'existe pas encore : Hive le crée vide.
-- =============================================================================
USE ${hivevar:db};

DROP TABLE IF EXISTS audit_rejects;
CREATE EXTERNAL TABLE audit_rejects (
  event_id STRING, event_ts STRING, event_date_raw STRING, event_hour INT,
  app_id STRING, team_id STRING, service_name STRING, environment STRING, region STRING,
  endpoint STRING, event_type STRING, severity STRING, status_code INT, response_time_ms INT,
  bytes_in BIGINT, bytes_out BIGINT, request_id STRING, trace_id STRING, session_id STRING,
  user_type STRING, channel STRING, dependency STRING, deployment_id STRING, build_version STRING,
  host STRING, pod_name STRING, retry_count INT, error_code STRING, is_sla_breach BOOLEAN,
  message STRING,
  raw_line STRING COMMENT 'ligne brute quand elle ne respecte pas le schéma',
  year STRING, month STRING, day STRING, source_file STRING, partition_date STRING,
  event_timestamp TIMESTAMP,
  reject_reason STRING COMMENT 'première règle de rejet violée'
)
COMMENT 'Lignes rejetées par le pipeline Spark, avec leur raison'
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '${hivevar:base_path}/audit/rejects';

DROP TABLE IF EXISTS audit_quality_daily;
CREATE EXTERNAL TABLE audit_quality_daily (
  app_id STRING, check_type STRING COMMENT 'reject ou warning', check_name STRING,
  failed_count BIGINT, valid_events BIGINT, failed_pct DOUBLE, run_id STRING
)
COMMENT 'Compteurs des contrôles qualité par jour et par application'
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '${hivevar:base_path}/audit/quality_daily';

DROP TABLE IF EXISTS audit_run_summary;
CREATE EXTERNAL TABLE audit_run_summary (
  run_id STRING,
  status STRING,
  started_at_utc STRING,
  finished_at_utc STRING,
  duration_seconds DOUBLE,
  spark STRUCT<application_id:STRING, application_name:STRING, spark_version:STRING,
               master:STRING, shuffle_partitions:STRING, partition_overwrite_mode:STRING>,
  parameters STRUCT<base_path:STRING, start_date:STRING, end_date:STRING, output_format:STRING,
                    shuffle_partitions:INT, incident_window_minutes:INT, incident_min_events:INT,
                    incident_error_rate:DOUBLE, incident_sla_rate:DOUBLE>,
  `input` STRUCT<dates_requested:INT, dates_found:INT, dates_missing:ARRAY<STRING>,
                 rows_read:BIGINT, reference_rows:MAP<STRING,BIGINT>>,
  quality STRUCT<rows_valid:BIGINT, rows_rejected:BIGINT,
                 rejected_by_reason:MAP<STRING,BIGINT>,
                 warnings:MAP<STRING,STRUCT<`count`:BIGINT, pct:DOUBLE>>>,
  results STRUCT<server_error_rate:DOUBLE, sla_breach_rate:DOUBLE, incidents:BIGINT,
                 incidents_by_severity:MAP<STRING,BIGINT>>,
  step_seconds MAP<STRING,DOUBLE>,
  error STRING
)
COMMENT 'Résumés d exécution JSON (un fichier par exécution du job Spark)'
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.JsonSerDe'
STORED AS TEXTFILE
LOCATION '${hivevar:base_path}/audit/run_summary';
