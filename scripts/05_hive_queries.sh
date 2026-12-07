#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# Phase 3 - Exécution des requêtes d'analyse Hive (hive/queries/*.sql), avec une
# trace par requête dans results/phase3/ (résultats + temps donnés par beeline).
# Prérequis : bash scripts/04_create_hive.sh (base et partitions à jour).
#
# Usage (dans le conteneur, utilisateur hadoop) :
#   bash scripts/05_hive_queries.sh                 # toutes les requêtes
#   bash scripts/05_hive_queries.sh q5              # seulement celles dont le nom commence par q5
# -----------------------------------------------------------------------------
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
DB="${DB:-dora_p08}"
HIVE_URL="${HIVE_URL:-jdbc:hive2://localhost:10000/default;auth=noSasl}"
BEELINE="${BEELINE:-${HIVE_HOME:-/opt/hive}/bin/beeline}"
OUT_DIR="${OUT_DIR:-$PROJECT_DIR/results/phase3}"
mkdir -p "$OUT_DIR"

for f in "$PROJECT_DIR"/hive/queries/${1:-q}*.sql; do
  name="$(basename "$f" .sql)"
  echo "=== $name ==="
  start=$(date +%s)
  {
    echo "# Résultats de hive/queries/$name.sql (tableaux, puis nombre de lignes et temps donnés par beeline)"
    # on ne garde que les tableaux de résultats, les temps et les éventuelles erreurs
    "$BEELINE" -u "$HIVE_URL" -n "$(whoami)" --silent=false --showHeader=true --outputformat=table \
      --hivevar db="$DB" -f "$f" 2>&1 | grep -E '^[|+]|selected \(|^Error|FAILED' || true
  } > "$OUT_DIR/$name.txt"
  echo "    $(grep -cE 'rows? selected' "$OUT_DIR/$name.txt") résultats, $(( $(date +%s) - start )) s -> $OUT_DIR/$name.txt"
done
