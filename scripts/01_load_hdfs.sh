#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# Phase 1 - Chargement du datalake fourni dans HDFS (à lancer DANS le conteneur,
# utilisateur hadoop, ou sur la gateway du cluster avec le compte étudiant).
#
# Usage :
#   bash scripts/01_load_hdfs.sh [DATALAKE_LOCAL] [HDFS_BASE]
# Valeurs par défaut :
#   DATALAKE_LOCAL = /home/$USER/datalake
#   HDFS_BASE      = /user/$USER/datalake
#
# Ce que fait le script :
#   1. vérifie la source locale et l'état de HDFS (safemode) ;
#   2. crée les 4 zones raw, reference, processed, audit ;
#   3. charge raw/ et reference/ en conservant l'arborescence fournie
#      (year=YYYY/month=MM/day=DD), seulement si la zone n'existe pas encore ;
#   4. vérifie le chargement : nombre de partitions, de fichiers, d'octets, et
#      empreinte MD5 d'un échantillon de fichiers (local vs HDFS) ;
#   5. protège raw/ et reference/ (chmod a-w) et prend un snapshot HDFS de raw/.
#
# Rejouable : une zone déjà chargée n'est jamais réécrite ; le script se contente
# de la revérifier. En cas d'écart, il s'arrête sans rien modifier.
# Il n'écrit JAMAIS dans une zone raw/ déjà présente.
# -----------------------------------------------------------------------------
set -euo pipefail

USER_NAME="$(whoami)"
LOCAL="${1:-/home/$USER_NAME/datalake}"
BASE="${2:-/user/$USER_NAME/datalake}"
SNAPSHOT_NAME="chargement_initial"
EXPECTED_ZONES="raw reference processed audit"

log()  { echo "[$(date '+%H:%M:%S')] $*"; }
fail() { echo "ERREUR : $*" >&2; exit 1; }

# Somme des tailles et nombre de fichiers d'un dossier local.
local_files() { find "$1" -type f | wc -l; }
local_bytes() { find "$1" -type f -printf '%s\n' | awk '{s+=$1} END {print s+0}'; }
# hdfs dfs -count : DIR_COUNT FILE_COUNT CONTENT_SIZE PATHNAME
hdfs_files()  { hdfs dfs -count "$1" | awk '{print $2}'; }
hdfs_bytes()  { hdfs dfs -count "$1" | awk '{print $3}'; }

echo "=== Phase 1 - chargement HDFS ==="
log "Source locale : $LOCAL"
log "Cible HDFS    : $BASE"

# --- 1. Pré-requis ------------------------------------------------------------
[ -d "$LOCAL/raw/application_logs" ] || fail "$LOCAL/raw/application_logs introuvable (lancer d'abord 00_copy_to_container.sh)"
[ -d "$LOCAL/reference" ]            || fail "$LOCAL/reference introuvable"
if hdfs dfsadmin -safemode get 2>/dev/null | grep -q "ON"; then
  fail "HDFS est en safemode : vérifier 'hdfs dfsadmin -report' avant de continuer"
fi

# --- 2. Zones -------------------------------------------------------------------
log "Création des zones (sans effet si elles existent déjà)"
hdfs dfs -mkdir -p "$BASE/processed" "$BASE/audit"

# --- 3. Chargement de raw/ et reference/ ---------------------------------------
for zone in raw reference; do
  if hdfs dfs -test -d "$BASE/$zone"; then
    log "Zone $zone déjà présente dans HDFS : pas de rechargement, vérification seulement"
  else
    log "Chargement de $zone ($(local_files "$LOCAL/$zone") fichiers, $(local_bytes "$LOCAL/$zone") octets)"
    hdfs dfs -put "$LOCAL/$zone" "$BASE/"
  fi
done

# --- 4. Vérifications -----------------------------------------------------------
log "Vérification local vs HDFS"
status=0
printf '%-10s %12s %12s %15s %15s %s\n' "zone" "fich_local" "fich_hdfs" "octets_local" "octets_hdfs" "résultat"
for zone in raw reference; do
  lf=$(local_files "$LOCAL/$zone"); hf=$(hdfs_files "$BASE/$zone")
  lb=$(local_bytes "$LOCAL/$zone"); hb=$(hdfs_bytes "$BASE/$zone")
  if [ "$lf" = "$hf" ] && [ "$lb" = "$hb" ]; then r="OK"; else r="ÉCART"; status=1; fi
  printf '%-10s %12s %12s %15s %15s %s\n' "$zone" "$lf" "$hf" "$lb" "$hb" "$r"
done

lp=$(find "$LOCAL/raw/application_logs" -mindepth 3 -maxdepth 3 -type d -name 'day=*' | wc -l)
hp=$(hdfs dfs -ls -d "$BASE/raw/application_logs/year=*/month=*/day=*" 2>/dev/null | grep -c 'day=' || true)
log "Partitions de logs (dossiers day=) : local=$lp hdfs=$hp"
[ "$lp" = "$hp" ] || status=1

log "Empreintes MD5 (premier, milieu et dernier jour de logs + un référentiel)"
mapfile -t days < <(cd "$LOCAL" && find raw/application_logs -name '*.csv' | sort)
sample=("${days[0]}" "${days[$(( ${#days[@]} / 2 ))]}" "${days[-1]}" "reference/deployments/deployments.csv")
for f in "${sample[@]}"; do
  m_local=$(md5sum "$LOCAL/$f" | cut -d' ' -f1)
  m_hdfs=$(hdfs dfs -cat "$BASE/$f" | md5sum | cut -d' ' -f1)
  if [ "$m_local" = "$m_hdfs" ]; then r="OK"; else r="ÉCART"; status=1; fi
  echo "  $r  $m_local  $f"
done

[ "$status" -eq 0 ] || fail "le contenu HDFS ne correspond pas à la source : rien n'a été modifié, vérifier manuellement $BASE"

# --- 5. Protection de raw/ et reference/ ---------------------------------------
log "Protection en écriture de raw/ et reference/ (chmod -R a-w)"
hdfs dfs -chmod -R a-w "$BASE/raw" "$BASE/reference"
perm=$(hdfs getconf -confKey dfs.permissions.enabled 2>/dev/null || echo "?")
log "dfs.permissions.enabled=$perm (si false, comme dans Docker, le chmod est déclaratif : le snapshot et le garde-fou Spark protègent raw/)"

if hdfs dfs -test -d "$BASE/raw/.snapshot/$SNAPSHOT_NAME" 2>/dev/null; then
  log "Snapshot $SNAPSHOT_NAME déjà présent sur raw/"
elif hdfs dfsadmin -allowSnapshot "$BASE/raw" >/dev/null 2>&1; then
  hdfs dfs -createSnapshot "$BASE/raw" "$SNAPSHOT_NAME" >/dev/null
  log "Snapshot créé : $BASE/raw/.snapshot/$SNAPSHOT_NAME"
else
  log "AVERTISSEMENT : snapshot impossible (droits administrateur HDFS requis, cas normal sur le cluster)"
fi

# --- Bilan ----------------------------------------------------------------------
echo
log "Bilan"
for z in $EXPECTED_ZONES; do
  hdfs dfs -test -d "$BASE/$z" || fail "zone $z absente"
done
hdfs dfs -ls "$BASE"
echo
hdfs dfs -du -s -h "$BASE"/raw "$BASE"/reference "$BASE"/processed "$BASE"/audit
echo
# 3 dernières partitions chargées (quelle que soit la période du jeu fourni)
hdfs dfs -ls -d "$BASE/raw/application_logs/year=*/month=*/day=*" | tail -n 3
echo
hdfs fsck "$BASE/raw" 2>/dev/null | grep -E "Status|Total size|Total files|Total blocks|Minimally replicated|Corrupt blocks" | head -n 6
echo
hdfs lsSnapshottableDir 2>/dev/null || true
echo "=== Phase 1 terminée : chargement vérifié ==="
