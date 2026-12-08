#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# Phase 5 - Indicateurs de l'analyse technique (spark/jobs/analysis_job.py).
# Lecture seule de processed/ ; sortie : results/phase5/indicateurs_analyse.txt
# Prérequis : pipeline Spark exécuté (scripts/02_run_spark.sh).
# Les messages Spark (stderr) vont dans un journal ; en cas d'échec, sa fin est
# affichée et le script s'arrête (code retour 1).
# -----------------------------------------------------------------------------
set -euo pipefail
PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BASE_PATH="${BASE_PATH:-/user/$(whoami)/datalake}"
OUT="${OUT:-$PROJECT_DIR/results/phase5/indicateurs_analyse.txt}"
LOG="${LOG:-${TMPDIR:-/tmp}/p08_analyse_spark.log}"
mkdir -p "$(dirname "$OUT")"
cd "$PROJECT_DIR/spark"
rm -f dora_pipeline.zip
(cd src && python3 -m zipfile -c ../dora_pipeline.zip dora_pipeline/)
echo "# Indicateurs d'analyse - $(date '+%Y-%m-%d %H:%M') - base $BASE_PATH (spark/jobs/analysis_job.py)" > "$OUT"
if ! spark-submit --master yarn --deploy-mode client \
      --num-executors "${NUM_EXECUTORS:-1}" --executor-cores "${EXECUTOR_CORES:-1}" \
      --executor-memory "${EXECUTOR_MEMORY:-640m}" --driver-memory 1g \
      --py-files dora_pipeline.zip jobs/analysis_job.py --base-path "$BASE_PATH" \
      >> "$OUT" 2> "$LOG"; then
  echo "ERREUR : le job d'analyse a échoué (journal Spark : $LOG)" >&2
  tail -30 "$LOG" >&2
  exit 1
fi
echo "$(grep -c '^###' "$OUT") sections -> $OUT (journal Spark : $LOG)"
