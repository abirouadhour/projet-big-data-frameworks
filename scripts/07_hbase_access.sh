#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# Phase 4 - Démonstration des 5 cas d'accès HBase (hbase/02_access_examples.hbase).
# Trace (résultats + temps « Took ») : results/phase4/acces_hbase.txt
# Prérequis : bash scripts/06_load_hbase.sh
# Variables : HBASE_NS (défaut dora_p08), DEMO_APP (défaut payment-api).
# Une erreur du shell HBase arrête le script (code retour 1).
# -----------------------------------------------------------------------------
set -euo pipefail
PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
export HBASE_NS="${HBASE_NS:-dora_p08}"
export DEMO_APP="${DEMO_APP:-payment-api}"
OUT="${OUT:-$PROJECT_DIR/results/phase4/acces_hbase.txt}"
mkdir -p "$(dirname "$OUT")"
hbase shell -n "$PROJECT_DIR/hbase/02_access_examples.hbase" 2>&1 \
  | grep -vE "^(SLF4J|WARNING)" > "$OUT"   # on garde les commandes (invite hbase:NNN) pour lire la trace
grep -E "^Valeurs|^###|row\(s\)|Took|=> ligne" "$OUT"
# Le shell HBase signale une erreur par « ERROR » (table absente, syntaxe, exception Ruby).
if grep -qE "^ERROR|NameError|NoMethodError|TableNotFoundException" "$OUT"; then
  echo "ERREUR dans les accès HBase :" >&2
  grep -E "^ERROR|NameError|NoMethodError|TableNotFoundException" "$OUT" | head -5 >&2
  exit 1
fi
echo "Trace complète : $OUT"
