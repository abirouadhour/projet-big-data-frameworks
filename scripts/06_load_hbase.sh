#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# Phase 4 - Chargement HBase (DANS le conteneur, utilisateur hadoop).
#   1. job Spark : export TSV (incidents, app_events et request_index sur N jours)
#      dans <base>/processed/hbase_export/<table>/ (jamais sous raw/) ;
#   2. hbase shell : namespace et tables (créées, ou vidées si elles existent) ;
#   3. ImportTsv (job MapReduce, comme au TP 07) pour chaque table ;
#   4. contrôle : lignes HBase = lignes exportées.
# Rejouable : relancer recharge exactement la même fenêtre.
#
# Usage :
#   bash scripts/06_load_hbase.sh                 # 7 derniers jours d'events_enriched
#   HBASE_DAYS=3 bash scripts/06_load_hbase.sh
# -----------------------------------------------------------------------------
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BASE_PATH="${BASE_PATH:-/user/$(whoami)/datalake}"
HBASE_DAYS="${HBASE_DAYS:-7}"
EXPORT="$BASE_PATH/processed/hbase_export"

# Colonnes de la famille d, dans l'ordre des fichiers TSV
# (identique à HBASE_COLUMNS dans spark/jobs/hbase_export_job.py).
declare -A COLUMNS=(
  [incidents]="app_id severity start_ts end_ts duration_minutes detection_rule event_count server_error_rate sla_breach_rate top_error_code deployment_id thresholds hdfs_path hive_partition"
  [app_events]="event_id event_ts status_code severity endpoint response_time_ms sla_ms sla_breach error_code deployment_id request_id hdfs_path hive_partition"
  [request_index]="app_events_key event_date hdfs_path"
)

echo "=== [1/4] Export Spark ($HBASE_DAYS jours) ==="
cd "$PROJECT_DIR/spark"
rm -f dora_pipeline.zip
(cd src && python3 -m zipfile -c ../dora_pipeline.zip dora_pipeline/)
spark-submit --master yarn --deploy-mode client \
  --num-executors "${NUM_EXECUTORS:-1}" --executor-cores "${EXECUTOR_CORES:-1}" \
  --executor-memory "${EXECUTOR_MEMORY:-640m}" --driver-memory 1g \
  --py-files dora_pipeline.zip jobs/hbase_export_job.py \
  --base-path "$BASE_PATH" --days "$HBASE_DAYS" 2>&1 | grep -E "^(===|incidents|app_events|request_index)"

echo "=== [2/4] Tables HBase ==="
hbase shell -n "$PROJECT_DIR/hbase/01_create_tables.hbase" 2>&1 | grep -vE "^(SLF4J|WARNING)|^\s*$"

echo "=== [3/4] ImportTsv ==="
for t in incidents app_events request_index; do
  cols="HBASE_ROW_KEY$(printf ',d:%s' ${COLUMNS[$t]})"
  echo "--- dora_p08:$t <- $EXPORT/$t"
  hbase org.apache.hadoop.hbase.mapreduce.ImportTsv \
    -Dimporttsv.columns="$cols" \
    -Dimporttsv.skip.empty.columns=true \
    -Dmapreduce.job.name="p08-importtsv-$t" \
    "dora_p08:$t" "$EXPORT/$t" 2>&1 | grep -E "Running job|completed successfully|Bad Lines|Map input records|Map output records|ERROR" || true
done

echo "=== [4/4] Contrôle des comptes (TSV exporté = lignes HBase) ==="
for t in incidents app_events request_index; do
  tsv=$(hdfs dfs -cat "$EXPORT/$t/part-*" | wc -l)
  hb=$(echo "count 'dora_p08:$t', INTERVAL => 1000000, CACHE => 10000" | hbase shell -n 2>/dev/null | grep -oE "^[0-9]+ row" | grep -oE "[0-9]+" || echo "?")
  printf "%-15s TSV=%-7s HBase=%-7s %s\n" "$t" "$tsv" "$hb" "$([ "$tsv" = "$hb" ] && echo OK || echo ECART)"
done
