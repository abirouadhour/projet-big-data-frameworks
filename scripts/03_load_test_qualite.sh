#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# JEU DE TEST QUALITÉ - chargement dans un Data Lake de test SÉPARÉ.
#
# Ce jeu contient des lignes volontairement fausses pour prouver que les règles
# de rejet fonctionnent. Il est chargé dans /user/<compte>/datalake_test_qualite,
# jamais sous /user/<compte>/datalake : la zone raw/ du vrai Data Lake n'est pas
# touchée. Les référentiels sont copiés depuis le vrai Data Lake (lecture seule).
#
# Le CSV piégé est généré par tests/make_test_dataset.py à partir de 20 lignes du
# 28/02/2026 du datalake fourni : aucune donnée de l'enseignant n'est versionnée.
#
# Usage (dans le conteneur, utilisateur hadoop) :
#   bash scripts/03_load_test_qualite.sh
#   BASE_PATH=/user/hadoop/datalake_test_qualite bash scripts/02_run_spark.sh --process-date 2026-03-01
# -----------------------------------------------------------------------------
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
REAL_BASE="${REAL_BASE:-/user/$(whoami)/datalake}"
TEST_BASE="${TEST_BASE:-/user/$(whoami)/datalake_test_qualite}"
LOCAL_TEST="$PROJECT_DIR/tests/datalake_test_qualite"
LOCAL_DATALAKE="${LOCAL_DATALAKE:-/home/$(whoami)/datalake}"
SOURCE_DAY="$LOCAL_DATALAKE/raw/application_logs/year=2026/month=02/day=28/application_logs.csv"

case "$TEST_BASE" in
  "$REAL_BASE"|"$REAL_BASE"/*) echo "ERREUR : le jeu de test doit être hors de $REAL_BASE" >&2; exit 1 ;;
esac
# Le CSV piégé est régénéré à chaque fois depuis le datalake fourni (non versionné).
[ -f "$SOURCE_DAY" ] || { echo "ERREUR : $SOURCE_DAY introuvable (lancer d'abord 00_copy_to_container.sh)" >&2; exit 1; }
python3 "$PROJECT_DIR/tests/make_test_dataset.py" "$SOURCE_DAY" "$LOCAL_TEST"

echo "Réinitialisation du Data Lake de TEST $TEST_BASE (le vrai Data Lake n'est pas concerné)"
hdfs dfs -rm -r -f -skipTrash "$TEST_BASE" >/dev/null 2>&1 || true
hdfs dfs -mkdir -p "$TEST_BASE/processed" "$TEST_BASE/audit"
hdfs dfs -put "$LOCAL_TEST/raw" "$TEST_BASE/"
hdfs dfs -cp "$REAL_BASE/reference" "$TEST_BASE/"
hdfs dfs -put -f "$LOCAL_TEST/LISEZMOI_JEU_DE_TEST.md" "$TEST_BASE/"
hdfs dfs -ls -R "$TEST_BASE" | grep -v "^d"
