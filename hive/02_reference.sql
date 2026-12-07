-- =============================================================================
-- Projet 08 - Hive : 02 - zone reference (6 référentiels CSV, non partitionnés)
-- Un dossier HDFS par référentiel = une table externe. Rejouable (DROP + CREATE
-- de tables externes : les fichiers ne sont jamais supprimés).
-- =============================================================================
USE ${hivevar:db};

DROP TABLE IF EXISTS ref_applications;
CREATE EXTERNAL TABLE ref_applications (
  app_id STRING, app_name STRING, team_id STRING, criticality STRING,
  runtime STRING, tier STRING, primary_region STRING
)
COMMENT 'Référentiel des 12 applications'
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '')
STORED AS TEXTFILE
LOCATION '${hivevar:base_path}/reference/applications'
TBLPROPERTIES ('skip.header.line.count' = '1');

DROP TABLE IF EXISTS ref_teams;
CREATE EXTERNAL TABLE ref_teams (
  team_id STRING, team_name STRING, domain STRING, location STRING
)
COMMENT 'Référentiel des 6 équipes'
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '')
STORED AS TEXTFILE
LOCATION '${hivevar:base_path}/reference/teams'
TBLPROPERTIES ('skip.header.line.count' = '1');

DROP TABLE IF EXISTS ref_team_budgets;
CREATE EXTERNAL TABLE ref_team_budgets (
  team_id STRING, budget_year INT, currency STRING, annual_budget BIGINT,
  cloud_budget BIGINT, run_budget BIGINT, compliance_budget BIGINT,
  run_budget_ratio DOUBLE, budget_domain STRING
)
COMMENT 'Budgets annuels par équipe (exercice 2026)'
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '')
STORED AS TEXTFILE
LOCATION '${hivevar:base_path}/reference/team_budgets'
TBLPROPERTIES ('skip.header.line.count' = '1');

DROP TABLE IF EXISTS ref_services;
CREATE EXTERNAL TABLE ref_services (
  service_name STRING, app_id STRING, endpoint STRING, audience STRING, criticality STRING
)
COMMENT 'Services exposés (un endpoint par application)'
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '')
STORED AS TEXTFILE
LOCATION '${hivevar:base_path}/reference/services'
TBLPROPERTIES ('skip.header.line.count' = '1');

DROP TABLE IF EXISTS ref_sla_contracts;
CREATE EXTERNAL TABLE ref_sla_contracts (
  app_id STRING, sla_ms INT, availability_target DOUBLE, rto_minutes INT, rpo_minutes INT
)
COMMENT 'Contrats SLA par application'
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '')
STORED AS TEXTFILE
LOCATION '${hivevar:base_path}/reference/sla_contracts'
TBLPROPERTIES ('skip.header.line.count' = '1');

DROP TABLE IF EXISTS ref_deployments;
CREATE EXTERNAL TABLE ref_deployments (
  deployment_id STRING, app_id STRING, build_version STRING,
  deployed_at TIMESTAMP COMMENT 'lu au format yyyy-MM-ddTHH:mm:ss (timestamp.formats)',
  strategy STRING
)
COMMENT 'Déploiements (48, du 5 au 20 janvier 2026)'
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('field.delim' = ',', 'serialization.null.format' = '',
                      'timestamp.formats' = 'yyyy-MM-dd\'T\'HH:mm:ss')
STORED AS TEXTFILE
LOCATION '${hivevar:base_path}/reference/deployments'
TBLPROPERTIES ('skip.header.line.count' = '1');
