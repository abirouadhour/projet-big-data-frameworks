-- =============================================================================
-- Projet 08 - Hive : 03 - zone processed (sorties Parquet du pipeline Spark)
-- Tables externes partitionnées par event_date : même découpage que les dossiers
-- HDFS écrits par Spark (event_date=YYYY-MM-DD). Les colonnes Parquet sont lues
-- par nom. Rejouable (DROP + CREATE de tables externes).
-- =============================================================================
USE ${hivevar:db};

DROP TABLE IF EXISTS events_enriched;
CREATE EXTERNAL TABLE events_enriched (
  event_id STRING, request_id STRING, trace_id STRING, session_id STRING,
  event_ts STRING, event_timestamp TIMESTAMP, event_hour INT,
  app_id STRING, app_name STRING, app_criticality STRING, runtime STRING, tier STRING,
  team_id STRING, team_name STRING, team_domain STRING, location STRING,
  service_name STRING, endpoint STRING, audience STRING, service_criticality STRING,
  environment STRING, region STRING, primary_region STRING, is_secondary_region BOOLEAN,
  event_type STRING, severity STRING, host STRING, pod_name STRING, dependency STRING,
  deployment_id STRING, build_version STRING, deployed_at TIMESTAMP, deployment_strategy STRING,
  user_type STRING, channel STRING,
  status_code INT, response_time_ms INT, bytes_in BIGINT, bytes_out BIGINT, retry_count INT,
  error_code STRING, message STRING,
  is_server_error BOOLEAN, is_client_error BOOLEAN,
  sla_ms INT, availability_target DOUBLE, rto_minutes INT, rpo_minutes INT,
  is_sla_breach BOOLEAN, sla_breach_computed BOOLEAN, latency_bucket STRING,
  warn_event_before_deploy BOOLEAN, warn_error_code_mismatch BOOLEAN,
  warn_unknown_deployment BOOLEAN, warn_sla_flag_mismatch BOOLEAN,
  source_file STRING, hdfs_path STRING, hive_partition STRING
)
COMMENT 'Événements valides enrichis par les 6 référentiels (1 fichier Parquet par jour, trié par app_id)'
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '${hivevar:base_path}/processed/events_enriched';

DROP TABLE IF EXISTS app_daily_metrics;
CREATE EXTERNAL TABLE app_daily_metrics (
  app_id STRING, app_name STRING, app_criticality STRING, team_id STRING,
  sla_ms INT, availability_target DOUBLE,
  event_count BIGINT, server_error_count BIGINT, client_error_count BIGINT, sla_breach_count BIGINT,
  avg_response_time_ms DOUBLE, p50_response_time_ms INT, p95_response_time_ms INT,
  p99_response_time_ms INT, max_response_time_ms INT,
  bytes_in BIGINT, bytes_out BIGINT, retry_count BIGINT, deployments_seen BIGINT,
  events_before_deploy BIGINT,
  server_error_rate DOUBLE, client_error_rate DOUBLE, sla_breach_rate DOUBLE,
  availability_pct DOUBLE, availability_met BOOLEAN
)
COMMENT 'Indicateurs quotidiens par application'
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '${hivevar:base_path}/processed/app_daily_metrics';

DROP TABLE IF EXISTS team_daily_metrics;
CREATE EXTERNAL TABLE team_daily_metrics (
  team_id STRING, team_name STRING, team_domain STRING,
  event_count BIGINT, app_count BIGINT, server_error_count BIGINT, client_error_count BIGINT,
  sla_breach_count BIGINT, avg_response_time_ms DOUBLE, p95_response_time_ms INT,
  server_error_rate DOUBLE, sla_breach_rate DOUBLE,
  budget_year INT, currency STRING, annual_budget BIGINT, run_budget BIGINT, cloud_budget BIGINT,
  run_budget_ratio DOUBLE, daily_run_budget DOUBLE, run_cost_per_1k_events DOUBLE
)
COMMENT 'Indicateurs quotidiens et budget run par équipe'
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '${hivevar:base_path}/processed/team_daily_metrics';

DROP TABLE IF EXISTS incidents;
CREATE EXTERNAL TABLE incidents (
  incident_id STRING, app_id STRING, app_name STRING, app_criticality STRING, team_id STRING,
  severity STRING, start_ts TIMESTAMP, end_ts TIMESTAMP, duration_minutes INT,
  window_count BIGINT, event_count BIGINT, server_error_count BIGINT, sla_breach_count BIGINT,
  server_error_rate DOUBLE, sla_breach_rate DOUBLE,
  max_response_time_ms INT, worst_p95_response_time_ms INT,
  top_error_code STRING, deployment_id STRING, detection_rule STRING, thresholds STRING,
  hdfs_path STRING, hive_partition STRING
)
COMMENT 'Incidents détectés (fenêtres d une heure fusionnées), partition = jour de début'
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION '${hivevar:base_path}/processed/incidents';

DROP TABLE IF EXISTS dora_metrics;
CREATE EXTERNAL TABLE dora_metrics (
  app_id STRING, app_name STRING, team_id STRING, criticality STRING,
  deployment_count BIGINT, failed_deployment_count BIGINT, incident_count BIGINT,
  mttr_minutes DOUBLE, period_start STRING, period_end STRING, period_days INT,
  deployment_frequency_per_week DOUBLE, change_failure_rate DOUBLE
)
COMMENT 'Indicateurs DORA par application sur la période de la dernière exécution'
STORED AS PARQUET
LOCATION '${hivevar:base_path}/processed/dora_metrics';
