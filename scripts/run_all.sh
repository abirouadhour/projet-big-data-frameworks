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
# Puis : contrôle que raw/ n'a pas bougé et copie du résumé JSON de l'exécution Spark.
# La chaîne s'arrête à la première étape en erreur (tous les contrôles sont bloquants).
#
# Prérequis : le datalake fourni est copié dans /home/<compte>/datalake
# (scripts/00_copy_to_container.sh depuis la machine hôte, ou scp sur le cluster).
#
# Traces : results/phase5/run_all.txt (résumé, versionné) et
#          results/phase5/run_all_complet.log (journal complet, non versionné).
#
# Usage :
#   bash scripts/run_all.sh                                    # toutes les dates présentes dans raw/
#   START_DATE=2026-01-01 END_DATE=2026-01-31 bash scripts/run_all.sh
#   # cluster : mêmes variables que les scripts appelés (voir README, « Exécution sur le cluster »)
# -----------------------------------------------------------------------------
set -euo pipefail
PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
export BASE_PATH="${BASE_PATH:-/user/$(whoami)/datalake}"
export DB="${DB:-dora_p08}"
export HBASE_NS="${HBASE_NS:-dora_p08}"
SPARK_EXTRA_ARGS="${SPARK_EXTRA_ARGS:-}"
RESULTS="$PROJECT_DIR/results/phase5"
mkdir -p "$RESULTS"
FULL_LOG="$RESULTS/run_all_complet.log"
SUMMARY="$RESULTS/run_all.txt"

# Tout ce qui suit est écrit à l'écran et dans le journal complet.
exec > >(tee "$FULL_LOG") 2>&1

step() {
  local name="$1"; shift
  local t0
  t0=$(date +%s)
  echo "################ $name ################"
  "$@"
  echo "---------------- $name : OK en $(( $(date +%s) - t0 )) s"
}

T0=$(date +%s)
echo "Démarrage $(date '+%Y-%m-%d %H:%M:%S') : base $BASE_PATH, Hive $DB, HBase $HBASE_NS"
step "1/7 HDFS"        bash "$PROJECT_DIR/scripts/01_load_hdfs.sh" "/home/$(whoami)/datalake" "$BASE_PATH"

# Plage de dates : par défaut, la première et la dernière partition présentes dans raw/.
if [ -z "${START_DATE:-}" ] || [ -z "${END_DATE:-}" ]; then
  DAYS=$(hdfs dfs -ls -d "$BASE_PATH/raw/application_logs/year=*/month=*/day=*" \
         | grep -oE "year=[0-9]{4}/month=[0-9]{2}/day=[0-9]{2}$" \
         | sed -E 's|year=([0-9]+)/month=([0-9]+)/day=([0-9]+)|\1-\2-\3|' | sort)
  START_DATE="${START_DATE:-$(echo "$DAYS" | head -1)}"
  END_DATE="${END_DATE:-$(echo "$DAYS" | tail -1)}"
fi
echo "Plage traitée : $START_DATE -> $END_DATE"

# shellcheck disable=SC2086
step "2/7 Spark"       bash "$PROJECT_DIR/scripts/02_run_spark.sh" --start-date "$START_DATE" --end-date "$END_DATE" $SPARK_EXTRA_ARGS
step "3/7 Hive (base)" bash "$PROJECT_DIR/scripts/04_create_hive.sh"
step "4/7 Hive (requêtes)" bash "$PROJECT_DIR/scripts/05_hive_queries.sh"
step "5/7 HBase (chargement)" bash "$PROJECT_DIR/scripts/06_load_hbase.sh"
step "6/7 HBase (accès)" bash "$PROJECT_DIR/scripts/07_hbase_access.sh"
step "7/7 Analyse"     bash "$PROJECT_DIR/scripts/08_analyse.sh"
echo "################ Chaîne complète terminée en $(( $(date +%s) - T0 )) s ################"

echo
echo "# Après la chaîne : raw/ inchangé"
hdfs dfs -count "$BASE_PATH/raw"
if hdfs dfs -test -d "$BASE_PATH/raw/.snapshot/chargement_initial"; then
  diff_out=$(hdfs snapshotDiff "$BASE_PATH/raw" chargement_initial . | grep -E "^[-+MR] " || true)
  echo "hdfs snapshotDiff raw chargement_initial . : ${diff_out:-aucune différence}"
else
  echo "pas de snapshot (droits administrateur HDFS absents, cas normal sur le cluster)"
fi

# Résumé JSON de l'exécution Spark de cette chaîne (le plus récent de audit/run_summary).
LAST_JSON=$(hdfs dfs -ls "$BASE_PATH/audit/run_summary/*.json" | awk '{print $NF}' | sort | tail -1)
hdfs dfs -cat "$LAST_JSON" > "$RESULTS/run_summary_run_all.json"
echo "Résumé d'exécution Spark copié : $LAST_JSON -> $RESULTS/run_summary_run_all.json"

# Résumé versionné : en-têtes d'étapes, contrôles et bilan, extraits du journal complet.
{
  echo "# scripts/run_all.sh - résumé produit automatiquement à partir de run_all_complet.log (non versionné)"
  grep -E "^(Démarrage|Plage traitée|#{16}|-{16}|raw |reference |[a-z_]+ +HDFS=|incidents +TSV=|app_events +TSV=|request_index +TSV=|[0-9]+ sections|# Après|hdfs snapshotDiff|pas de snapshot|Résumé d'exécution)" "$FULL_LOG" \
    | grep -v "^raw/" || true
  hdfs dfs -count "$BASE_PATH/raw"
} > "$SUMMARY"
echo "Résumé : $SUMMARY"
