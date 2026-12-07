"""Schémas explicites (StructType) des logs et des six référentiels.

Aucune inférence de schéma : le contrat de données est écrit ici. Les types
numériques et booléens sont imposés dès la lecture ; une valeur qui ne respecte
pas son type rend la ligne « corrompue » (colonne _corrupt_record), ce qui permet
de la rejeter au lieu de la perdre silencieusement.
"""
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

CORRUPT_COL = "_corrupt_record"

# 30 colonnes, dans l'ordre exact du fichier CSV fourni.
LOG_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_ts", StringType(), True),         # converti par to_timestamp pour contrôler le format
    StructField("event_date", StringType(), True),       # comparé au dossier de partition
    StructField("event_hour", IntegerType(), True),
    StructField("app_id", StringType(), True),
    StructField("team_id", StringType(), True),
    StructField("service_name", StringType(), True),
    StructField("environment", StringType(), True),
    StructField("region", StringType(), True),
    StructField("endpoint", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("severity", StringType(), True),
    StructField("status_code", IntegerType(), True),
    StructField("response_time_ms", IntegerType(), True),
    StructField("bytes_in", LongType(), True),
    StructField("bytes_out", LongType(), True),
    StructField("request_id", StringType(), True),
    StructField("trace_id", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("user_type", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("dependency", StringType(), True),
    StructField("deployment_id", StringType(), True),
    StructField("build_version", StringType(), True),
    StructField("host", StringType(), True),
    StructField("pod_name", StringType(), True),
    StructField("retry_count", IntegerType(), True),
    StructField("error_code", StringType(), True),
    StructField("is_sla_breach", BooleanType(), True),
    StructField("message", StringType(), True),
    StructField(CORRUPT_COL, StringType(), True),        # ligne brute si la ligne ne respecte pas le schéma
])

# Champs sans lesquels un événement est inexploitable (règle de rejet).
MANDATORY_LOG_FIELDS = [
    "event_id", "event_ts", "event_date", "app_id", "status_code", "response_time_ms",
]

APPLICATIONS_SCHEMA = StructType([
    StructField("app_id", StringType(), False),
    StructField("app_name", StringType(), True),
    StructField("team_id", StringType(), True),
    StructField("criticality", StringType(), True),
    StructField("runtime", StringType(), True),
    StructField("tier", StringType(), True),
    StructField("primary_region", StringType(), True),
])

TEAMS_SCHEMA = StructType([
    StructField("team_id", StringType(), False),
    StructField("team_name", StringType(), True),
    StructField("domain", StringType(), True),
    StructField("location", StringType(), True),
])

TEAM_BUDGETS_SCHEMA = StructType([
    StructField("team_id", StringType(), False),
    StructField("budget_year", IntegerType(), True),
    StructField("currency", StringType(), True),
    StructField("annual_budget", LongType(), True),
    StructField("cloud_budget", LongType(), True),
    StructField("run_budget", LongType(), True),
    StructField("compliance_budget", LongType(), True),
    StructField("run_budget_ratio", DoubleType(), True),
    StructField("budget_domain", StringType(), True),
])

SERVICES_SCHEMA = StructType([
    StructField("service_name", StringType(), False),
    StructField("app_id", StringType(), True),
    StructField("endpoint", StringType(), True),
    StructField("audience", StringType(), True),
    StructField("criticality", StringType(), True),
])

SLA_CONTRACTS_SCHEMA = StructType([
    StructField("app_id", StringType(), False),
    StructField("sla_ms", IntegerType(), True),
    StructField("availability_target", DoubleType(), True),
    StructField("rto_minutes", IntegerType(), True),
    StructField("rpo_minutes", IntegerType(), True),
])

DEPLOYMENTS_SCHEMA = StructType([
    StructField("deployment_id", StringType(), False),
    StructField("app_id", StringType(), True),
    StructField("build_version", StringType(), True),
    StructField("deployed_at", StringType(), True),      # converti en timestamp dans io.read_references
    StructField("strategy", StringType(), True),
])

REFERENCE_SCHEMAS = {
    "applications": APPLICATIONS_SCHEMA,
    "teams": TEAMS_SCHEMA,
    "team_budgets": TEAM_BUDGETS_SCHEMA,
    "services": SERVICES_SCHEMA,
    "sla_contracts": SLA_CONTRACTS_SCHEMA,
    "deployments": DEPLOYMENTS_SCHEMA,
}
