#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# Phase 2 - Lancement du pipeline Spark sur YARN (à lancer DANS le conteneur,
# utilisateur hadoop, ou sur la gateway du cluster).
#
# Usage :
#   bash scripts/02_run_spark.sh --process-date 2026-01-15
#   bash scripts/02_run_spark.sh --start-date 2025-12-01 --end-date 2026-02-28
#   DB=dora_p08_test BASE_PATH=/user/hadoop/datalake_test_qualite bash scripts/02_run_spark.sh --process-date 2026-03-01
#
# Variables : BASE_PATH (racine HDFS), DB (base Hive écrite dans la colonne
# hive_partition, la même que pour 04_create_hive.sh), NUM_EXECUTORS,
# EXECUTOR_CORES, EXECUTOR_MEMORY, DRIVER_MEMORY.
# Tous les arguments sont transmis au job (voir spark/jobs/dora_pipeline_job.py).
# Ressources : YARN du conteneur = 2 Go et 2 vCPU au total. ApplicationMaster
# (512 Mo + 384 Mo de marge) + 1 exécuteur (640 Mo + 384 Mo) = 1,9 Go : tient
# dans la limite. Sur le cluster, augmenter NUM_EXECUTORS / EXECUTOR_MEMORY.
# -----------------------------------------------------------------------------
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BASE_PATH="${BASE_PATH:-/user/$(whoami)/datalake}"
DB="${DB:-dora_p08}"            # base Hive citée dans la colonne hive_partition
NUM_EXECUTORS="${NUM_EXECUTORS:-1}"
EXECUTOR_CORES="${EXECUTOR_CORES:-1}"
EXECUTOR_MEMORY="${EXECUTOR_MEMORY:-640m}"
DRIVER_MEMORY="${DRIVER_MEMORY:-1g}"

cd "$PROJECT_DIR/spark"
rm -f dora_pipeline.zip
(cd src && python3 -m zipfile -c ../dora_pipeline.zip dora_pipeline/)

echo "=== spark-submit : base=$BASE_PATH db=$DB args=$* ==="
start=$(date +%s)
set +e
spark-submit \
  --master yarn \
  --deploy-mode client \
  --num-executors "$NUM_EXECUTORS" \
  --executor-cores "$EXECUTOR_CORES" \
  --executor-memory "$EXECUTOR_MEMORY" \
  --driver-memory "$DRIVER_MEMORY" \
  --py-files dora_pipeline.zip \
  jobs/dora_pipeline_job.py \
  --base-path "$BASE_PATH" --hive-db "$DB" \
  "$@"
rc=$?
echo "=== durée totale spark-submit (secondes) : $(( $(date +%s) - start )) ; code retour : $rc ==="
exit $rc
