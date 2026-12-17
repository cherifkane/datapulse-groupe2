#!/usr/bin/env bash
# L3-1 : pipeline batch complet, mois par mois, rejouable.
#
#   ./spark/batch/run_pipeline.sh                 # janvier à juin 2025
#   ./spark/batch/run_pipeline.sh 2025-03-01      # un seul mois (rejeu : même résultat)
#   ./spark/batch/run_pipeline.sh 2025-01-01 2025-02-01
#
# À lancer là où spark-submit est installé et où le dépôt est monté, par exemple dans le
# conteneur du planificateur Airflow (le dossier spark/ y est monté dans /opt/jobs) :
#   docker compose exec airflow-scheduler bash /opt/jobs/batch/run_pipeline.sh
#
# Variables facultatives :
#   SUBMIT   commande de soumission (défaut : spark-submit sur le master du cluster)
#   OUT_DIR  dossier des mesures (défaut : docs/mesures, ou /tmp/mesures si absent)
#   SKIP_INIT=1  ne pas rejouer init_lakehouse.py
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SUBMIT="${SUBMIT:-spark-submit --master spark://spark-master:7077 --deploy-mode client --driver-memory 512m --executor-memory 1g --total-executor-cores 2}"
OUT_DIR="${OUT_DIR:-$HERE/../../docs/mesures}"
mkdir -p "$OUT_DIR" 2>/dev/null || OUT_DIR=/tmp/mesures && mkdir -p "$OUT_DIR"
TIMES="$OUT_DIR/pipeline_temps.csv"

MONTHS=("$@")
if [ ${#MONTHS[@]} -eq 0 ]; then
  MONTHS=(2025-01-01 2025-02-01 2025-03-01 2025-04-01 2025-05-01 2025-06-01)
fi

[ -s "$TIMES" ] || echo "debut_utc,etape,date,secondes,code_sortie" > "$TIMES"

# etape <nom> <date|-> <script> [args...] : exécute, chronomètre, consigne, s'arrête à la 1re erreur.
etape() {
  local nom="$1" date="$2"; shift 2
  local t0 t1 rc=0
  t0=$(date +%s)
  # shellcheck disable=SC2086
  $SUBMIT "$@" || rc=$?
  t1=$(date +%s)
  echo "$(date -u -d "@$t0" +%FT%TZ),$nom,$date,$((t1 - t0)),$rc" >> "$TIMES"
  if [ "$rc" -ne 0 ]; then
    echo "ECHEC : $nom ($date), code $rc. Voir $TIMES" >&2
    exit "$rc"
  fi
}

[ "${SKIP_INIT:-0}" = "1" ] || etape init - "$HERE/init_lakehouse.py"

for m in "${MONTHS[@]}"; do
  etape bronze "$m" "$HERE/bronze_load.py" --date "$m"
  etape silver "$m" "$HERE/bronze_to_silver.py" --date "$m"
  etape gold_etoile "$m" "$HERE/silver_to_gold.py" --date "$m" --steps star
done

# Références et indicateurs : calculés une seule fois, sur tout l'historique chargé.
etape gold_refs - "$HERE/silver_to_gold.py" --date "${MONTHS[${#MONTHS[@]}-1]}" --steps refs,aggs
etape comptages - "$HERE/table_counts.py" --json "$OUT_DIR/lignes_par_zone.json"

echo "Terminé. Temps : $TIMES ; comptages : $OUT_DIR/lignes_par_zone.json"
