#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# Phase 3 - Création complète et rejouable de la base Hive (DANS le conteneur,
# utilisateur hadoop, ou sur la gateway du cluster).
#
# Exécute dans l'ordre hive/00_database.sql ... hive/05_partitions.sql, puis
# compare le nombre de partitions connues de Hive aux dossiers présents sur HDFS.
# Peut être relancé autant de fois que voulu : toutes les tables sont EXTERNES,
# DROP/CREATE ne touche que les métadonnées, jamais les fichiers.
#
# Usage :
#   bash scripts/04_create_hive.sh
#   DB=dora_p08_test BASE_PATH=/user/hadoop/datalake_test_qualite bash scripts/04_create_hive.sh
#   HIVE_URL='jdbc:hive2://<serveur>:10000/default' bash scripts/04_create_hive.sh   # cluster
# -----------------------------------------------------------------------------
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
DB="${DB:-dora_p08}"
BASE_PATH="${BASE_PATH:-/user/$(whoami)/datalake}"
HIVE_URL="${HIVE_URL:-jdbc:hive2://localhost:10000/default;auth=noSasl}"
BEELINE="${BEELINE:-${HIVE_HOME:-/opt/hive}/bin/beeline}"

run_sql() {
  echo "=== $(basename "$1") (db=$DB, base_path=$BASE_PATH) ==="
  "$BEELINE" -u "$HIVE_URL" -n "$(whoami)" --silent=false --showHeader=true \
    --outputformat=table --hivevar db="$DB" --hivevar base_path="$BASE_PATH" -f "$1" 2>&1 \
    | grep -vE "^(SLF4J|WARNING|log4j|INFO  :|WARN  :)|^\s*$"
}

for f in "$PROJECT_DIR"/hive/0[0-5]_*.sql; do
  run_sql "$f"
done

echo "=== Contrôle : partitions Hive = dossiers HDFS ? ==="
ECARTS=0
check() {  # table  chemin  profondeur
  local hdfs_n hive_n
  hdfs_n=$(hdfs dfs -ls -d "$2"$3 2>/dev/null | grep -c "^d" || true)
  hive_n=$("$BEELINE" -u "$HIVE_URL" -n "$(whoami)" --silent=true --showHeader=false \
           --outputformat=tsv2 -e "SHOW PARTITIONS $DB.$1" 2>/dev/null | grep -c "=" || true)
  if [ "$hdfs_n" = "$hive_n" ]; then status=OK; else status=ECART; ECARTS=$((ECARTS + 1)); fi
  printf "%-22s HDFS=%-4s Hive=%-4s %s\n" "$1" "$hdfs_n" "$hive_n" "$status"
}
check raw_application_logs "$BASE_PATH/raw/application_logs" "/year=*/month=*/day=*"
check events_enriched      "$BASE_PATH/processed/events_enriched" "/event_date=*"
check app_daily_metrics    "$BASE_PATH/processed/app_daily_metrics" "/event_date=*"
check team_daily_metrics   "$BASE_PATH/processed/team_daily_metrics" "/event_date=*"
check incidents            "$BASE_PATH/processed/incidents" "/event_date=*"
check audit_rejects        "$BASE_PATH/audit/rejects" "/event_date=*"
check audit_quality_daily  "$BASE_PATH/audit/quality_daily" "/event_date=*"

# Un écart arrête la chaîne (run_all.sh) : la base Hive ne reflète pas HDFS.
if [ "$ECARTS" -gt 0 ]; then
  echo "ERREUR : $ECARTS table(s) avec des partitions Hive différentes des dossiers HDFS" >&2
  exit 1
fi
