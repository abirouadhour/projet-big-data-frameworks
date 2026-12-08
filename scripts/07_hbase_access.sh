#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# Phase 4 - Démonstration des 5 cas d'accès HBase (hbase/02_access_examples.hbase).
# Trace (résultats + temps « Took ») : results/phase4/acces_hbase.txt
# Prérequis : bash scripts/06_load_hbase.sh
# -----------------------------------------------------------------------------
set -euo pipefail
PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
OUT="${OUT:-$PROJECT_DIR/results/phase4/acces_hbase.txt}"
mkdir -p "$(dirname "$OUT")"
hbase shell -n "$PROJECT_DIR/hbase/02_access_examples.hbase" 2>&1 \
  | grep -vE "^(SLF4J|WARNING)" > "$OUT"   # on garde les commandes (invite hbase:NNN) pour lire la trace
grep -E "^###|row\(s\)|Took|=> ligne" "$OUT"
echo "Trace complète : $OUT"
