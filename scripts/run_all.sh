#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# Chaîne complète, de HDFS à HBase, en une commande (DANS le conteneur, utilisateur
# hadoop, ou sur la gateway du cluster). Chaque étape est rejouable :
#   1. 01_load_hdfs.sh      chargement (ou simple revérification) de raw/ et reference/
#   2. 02_run_spark.sh      pipeline Spark sur la plage demandée
#   3. 04_create_hive.sh    base Hive, tables externes, partitions contrôlées
#   4. 05_hive_queries.sh   requêtes d'analyse -> results/phase3/
#   5. 06_load_hbase.sh     export + ImportTsv + contrôle des comptes
#   6. 07_hbase_access.sh   5 cas d'accès HBase -> results/phase4/
#   7. 08_analyse.sh        indicateurs de l'analyse -> results/phase5/
# Prérequis : le datalake fourni est copié dans /home/<compte>/datalake
# (scripts/00_copy_to_container.sh depuis la machine hôte, ou scp sur le cluster).
#
# Usage :
#   bash scripts/run_all.sh                                    # 2025-12-01 -> 2026-02-28
#   START_DATE=2026-01-01 END_DATE=2026-01-31 bash scripts/run_all.sh
#   # cluster : mêmes variables que les scripts appelés, par exemple
#   NUM_EXECUTORS=4 EXECUTOR_CORES=2 EXECUTOR_MEMORY=2g HIVE_URL='jdbc:hive2://<serveur>:10000/default' bash scripts/run_all.sh
# -----------------------------------------------------------------------------
set -euo pipefail
PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
START_DATE="${START_DATE:-2025-12-01}"
END_DATE="${END_DATE:-2026-02-28}"
SPARK_EXTRA_ARGS="${SPARK_EXTRA_ARGS:-}"

step() {
  local name="$1"; shift
  local t0=$(date +%s)
  echo "################ $name ################"
  "$@"
  echo "---------------- $name : OK en $(( $(date +%s) - t0 )) s"
}

T0=$(date +%s)
step "1/7 HDFS"        bash "$PROJECT_DIR/scripts/01_load_hdfs.sh"
# shellcheck disable=SC2086
step "2/7 Spark"       bash "$PROJECT_DIR/scripts/02_run_spark.sh" --start-date "$START_DATE" --end-date "$END_DATE" $SPARK_EXTRA_ARGS
step "3/7 Hive (base)" bash "$PROJECT_DIR/scripts/04_create_hive.sh"
step "4/7 Hive (requêtes)" bash "$PROJECT_DIR/scripts/05_hive_queries.sh"
step "5/7 HBase (chargement)" bash "$PROJECT_DIR/scripts/06_load_hbase.sh"
step "6/7 HBase (accès)" bash "$PROJECT_DIR/scripts/07_hbase_access.sh"
step "7/7 Analyse"     bash "$PROJECT_DIR/scripts/08_analyse.sh"
echo "################ Chaîne complète terminée en $(( $(date +%s) - T0 )) s ################"
