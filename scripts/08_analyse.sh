#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# Phase 5 - Indicateurs de l'analyse technique (spark/jobs/analysis_job.py).
# Lecture seule de processed/ ; sortie : results/phase5/indicateurs_analyse.txt
# Prérequis : pipeline Spark exécuté (scripts/02_run_spark.sh).
# -----------------------------------------------------------------------------
set -euo pipefail
PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BASE_PATH="${BASE_PATH:-/user/$(whoami)/datalake}"
OUT="${OUT:-$PROJECT_DIR/results/phase5/indicateurs_analyse.txt}"
mkdir -p "$(dirname "$OUT")"
cd "$PROJECT_DIR/spark"
rm -f dora_pipeline.zip
(cd src && python3 -m zipfile -c ../dora_pipeline.zip dora_pipeline/)
{
  echo "# Indicateurs d'analyse - $(date '+%Y-%m-%d %H:%M') - base $BASE_PATH (spark/jobs/analysis_job.py)"
  spark-submit --master yarn --deploy-mode client \
    --num-executors "${NUM_EXECUTORS:-1}" --executor-cores "${EXECUTOR_CORES:-1}" \
    --executor-memory "${EXECUTOR_MEMORY:-640m}" --driver-memory 1g \
    --py-files dora_pipeline.zip jobs/analysis_job.py --base-path "$BASE_PATH" 2>/dev/null
} > "$OUT"
echo "$(grep -c '^###' "$OUT") sections -> $OUT"
