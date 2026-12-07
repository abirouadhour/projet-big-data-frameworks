#!/usr/bin/env bash
# -----------------------------------------------------------------------------
# Phase 1 - Étape 0 (côté machine hôte) : copier le datalake fourni et le projet
# dans le conteneur Docker du TP 01, sans modifier son docker-compose.yml.
#
# Usage (Linux, macOS ou Git Bash sous Windows), depuis la racine du projet :
#   bash scripts/00_copy_to_container.sh <chemin/vers/datalake>
# Exemple :
#   bash scripts/00_copy_to_container.sh ../tp/08-dora-industrialisation/datalake
#
# Résultat dans le conteneur (utilisateur hadoop) :
#   /home/hadoop/datalake   copie locale du datalake fourni (source du chargement HDFS)
#   /home/hadoop/projet08   copie du projet (scripts, code Spark, Hive, HBase)
#
# Rejouable : `docker cp src/. dest/` recopie le contenu au même endroit
# (aucune imbrication datalake/datalake, aucune suppression).
# -----------------------------------------------------------------------------
set -euo pipefail

CONTAINER="${CONTAINER:-tp-hadoop}"
DATALAKE_SRC="${1:?Usage : $0 <chemin/vers/datalake>}"
PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"

# Git Bash : convertir les chemins Windows pour docker.exe et désactiver la
# conversion automatique des chemins du conteneur (/home/...).
if command -v cygpath >/dev/null 2>&1; then
  DATALAKE_SRC="$(cygpath -m "$(cd "$DATALAKE_SRC" && pwd)")"
  PROJECT_DIR="$(cygpath -m "$PROJECT_DIR")"
  export MSYS_NO_PATHCONV=1
fi

for d in raw/application_logs reference; do
  [ -d "$DATALAKE_SRC/$d" ] || { echo "ERREUR : $DATALAKE_SRC/$d introuvable" >&2; exit 1; }
done

docker inspect -f '{{.State.Running}}' "$CONTAINER" 2>/dev/null | grep -q true \
  || { echo "ERREUR : le conteneur $CONTAINER ne tourne pas (docker compose up -d dans tp/01-big-data-hadoop)" >&2; exit 1; }

echo "[1/3] Création des dossiers de travail dans $CONTAINER"
docker exec -u hadoop "$CONTAINER" mkdir -p /home/hadoop/datalake /home/hadoop/projet08

echo "[2/3] Copie du datalake ($DATALAKE_SRC) -> $CONTAINER:/home/hadoop/datalake"
docker cp "$DATALAKE_SRC/." "$CONTAINER:/home/hadoop/datalake/"

echo "[3/3] Copie du projet ($PROJECT_DIR) -> $CONTAINER:/home/hadoop/projet08"
docker cp "$PROJECT_DIR/." "$CONTAINER:/home/hadoop/projet08/"

# docker cp dépose les fichiers en root : on les rend à l'utilisateur hadoop.
docker exec -u root "$CONTAINER" chown -R hadoop:hadoop /home/hadoop/datalake /home/hadoop/projet08

echo "Copie terminée :"
docker exec -u hadoop "$CONTAINER" bash -c \
  'echo "  fichiers datalake : $(find /home/hadoop/datalake -type f | wc -l)"; echo "  octets datalake   : $(find /home/hadoop/datalake -type f -printf "%s\n" | awk "{s+=\$1} END {print s}")"'
echo "Étape suivante : docker exec -it --user hadoop $CONTAINER bash /home/hadoop/projet08/scripts/01_load_hdfs.sh"
