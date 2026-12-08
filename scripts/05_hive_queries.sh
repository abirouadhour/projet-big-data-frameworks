#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# Phase 3 - Exécution des requêtes d'analyse Hive (hive/queries/q*.sql), avec une
# trace par requête dans results/phase3/ (résultats + temps donnés par beeline).
# Prérequis : bash scripts/04_create_hive.sh (base et partitions à jour).
#
# Usage (dans le conteneur, utilisateur hadoop, ou sur la gateway du cluster) :
#   bash scripts/05_hive_queries.sh                 # toutes les requêtes
#   bash scripts/05_hive_queries.sh q5              # seulement celles dont le nom commence par q5
#
# Variables :
#   DB, BASE_PATH, HIVE_URL   comme pour 04_create_hive.sh
#   HIVE_SETTINGS             réglages de session chargés avant chaque requête (beeline -i) :
#                             hive/queries/00_reglages_docker.sql (défaut) ou 00_reglages_cluster.sql
#   DEMO_DATE                 jour des requêtes filtrées (défaut : jour du milieu des partitions)
#   DEMO_APP, DEMO_TEAM       application et équipe des requêtes filtrées
#                             (défaut : payment-api si elle existe, sinon la première du référentiel ;
#                             l'équipe est celle de l'application dans le référentiel)
# Une erreur beeline arrête le script (code retour non nul).
# -----------------------------------------------------------------------------
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
DB="${DB:-dora_p08}"
BASE_PATH="${BASE_PATH:-/user/$(whoami)/datalake}"
HIVE_URL="${HIVE_URL:-jdbc:hive2://localhost:10000/default;auth=noSasl}"
BEELINE="${BEELINE:-${HIVE_HOME:-/opt/hive}/bin/beeline}"
HIVE_SETTINGS="${HIVE_SETTINGS:-$PROJECT_DIR/hive/queries/00_reglages_docker.sql}"
OUT_DIR="${OUT_DIR:-$PROJECT_DIR/results/phase3}"
mkdir -p "$OUT_DIR"

# --- Valeurs de démonstration, lues dans les données (rien n'est figé sur le jeu Docker)
if [ -z "${DEMO_DATE:-}" ]; then
  DEMO_DATE=$(hdfs dfs -ls -d "$BASE_PATH/processed/events_enriched/event_date=*" \
              | grep -oE "[0-9]{4}-[0-9]{2}-[0-9]{2}$" | sort \
              | awk '{d[NR]=$0} END {print d[int(NR/2)+1]}')
fi
APPS=$(hdfs dfs -cat "$BASE_PATH/reference/applications/*" | tail -n +2)
if [ -z "${DEMO_APP:-}" ]; then
  DEMO_APP=$(echo "$APPS" | cut -d, -f1 | grep -x "payment-api" || echo "$APPS" | head -1 | cut -d, -f1)
fi
DEMO_TEAM="${DEMO_TEAM:-$(echo "$APPS" | awk -F, -v a="$DEMO_APP" '$1 == a {print $3}')}"
WEEK_START=$(date -d "$DEMO_DATE -3 days" +%F)
WEEK_END=$(date -d "$DEMO_DATE +3 days" +%F)
MONTH_START=$(date -d "$DEMO_DATE" +%Y-%m-01)
MONTH_END=$(date -d "$MONTH_START +1 month -1 day" +%F)
echo "Démonstration : jour $DEMO_DATE, semaine $WEEK_START..$WEEK_END, mois $MONTH_START..$MONTH_END, application $DEMO_APP, équipe $DEMO_TEAM"

# --- Abrège les listes de partitions d'EXPLAIN DEPENDENCY (90 noms par ligne sinon)
# et indique combien de partitions Hive va lire.
abbreviate_explain() {
  awk '
    /"input_partitions"/ {
      n = gsub(/"partitionName"/, "&")
      if (n > 3) {
        s = $0; out = ""
        for (k = 0; k < 3; k++) {                       # garde les 3 premières partitions
          i = index(s, "\"partitionName\""); out = out substr(s, 1, i + 14); s = substr(s, i + 15)
        }
        out = out substr(s, 1, index(s, "}")) ", ... ]} |"
        print out "   <-- " n " partitions lues (liste abrégée par 05_hive_queries.sh)"
      } else {
        print $0 "   <-- " n " partition" (n > 1 ? "s lues" : " lue")
      }
      next
    }
    { print }'
}

for f in "$PROJECT_DIR"/hive/queries/${1:-q}*.sql; do
  name="$(basename "$f" .sql)"
  echo "=== $name ==="
  start=$(date +%s)
  raw="$(mktemp)"
  set +e
  "$BEELINE" -u "$HIVE_URL" -n "$(whoami)" --silent=false --showHeader=true --outputformat=table \
    -i "$HIVE_SETTINGS" \
    --hivevar db="$DB" --hivevar demo_date="$DEMO_DATE" \
    --hivevar demo_year="${DEMO_DATE:0:4}" --hivevar demo_month="${DEMO_DATE:5:2}" --hivevar demo_day="${DEMO_DATE:8:2}" \
    --hivevar week_start="$WEEK_START" --hivevar week_end="$WEEK_END" \
    --hivevar month_start="$MONTH_START" --hivevar month_end="$MONTH_END" \
    --hivevar demo_app="$DEMO_APP" --hivevar demo_team="$DEMO_TEAM" \
    -f "$f" > "$raw" 2>&1
  rc=$?
  set -e
  {
    echo "# Résultats de hive/queries/$name.sql (tableaux, puis nombre de lignes et temps donnés par beeline)"
    echo "# Valeurs : jour $DEMO_DATE, semaine $WEEK_START..$WEEK_END, mois $MONTH_START..$MONTH_END, application $DEMO_APP, équipe $DEMO_TEAM"
    # on ne garde que les tableaux de résultats, les temps et les éventuelles erreurs
    grep -E '^[|+]|selected \(|^Error|FAILED' "$raw" | abbreviate_explain || true
  } > "$OUT_DIR/$name.txt"
  if [ "$rc" -ne 0 ] || grep -qE '^Error|FAILED' "$raw"; then
    echo "ERREUR dans $name (code beeline $rc) :" >&2
    grep -E '^Error|FAILED' "$raw" | head -5 >&2 || tail -20 "$raw" >&2
    rm -f "$raw"
    exit 1
  fi
  rm -f "$raw"
  echo "    $(grep -cE 'rows? selected' "$OUT_DIR/$name.txt") résultats, $(( $(date +%s) - start )) s -> $OUT_DIR/$name.txt"
done
