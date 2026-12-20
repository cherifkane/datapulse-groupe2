#!/usr/bin/env bash
# verify.sh : état de la plateforme DataPulse en moins de 2 minutes (R11 / Étape 9).
#   ./verify.sh            affiche l'état ; code de sortie 1 si une vérification échoue
#   ./verify.sh --quick    saute les comptages Iceberg (les plus lents)
# À lancer depuis la racine du dépôt, là où tourne `docker compose`.
set -uo pipefail
cd "$(dirname "$0")"

QUICK=0; [ "${1:-}" = "--quick" ] && QUICK=1
TOPIC="${KAFKA_TOPIC:-trips}"
FAILS=0; START=$SECONDS
DC="docker compose"

ok()   { printf '  \033[32mOK\033[0m     %s\n' "$*"; }
ko()   { printf '  \033[31mÉCHEC\033[0m  %s\n' "$*"; FAILS=$((FAILS+1)); }
info() { printf '  ..     %s\n' "$*"; }
title(){ printf '\n== %s ==\n' "$*"; }
run()  { timeout "$1" "${@:2}" 2>/dev/null; }          # run <secondes> <commande...>

echo "DataPulse – verify.sh – $(date -u '+%Y-%m-%d %H:%M:%S UTC')"

# ------------------------------------------------------------------ 1. services
title "1. Services Docker"
SERVICES="namenode datanode kafka kafdrop postgres spark-master spark-worker spark-thrift cassandra \
airflow-webserver airflow-scheduler producer streaming grafana api console caddy"
for s in $SERVICES; do
  state=$($DC ps --format '{{.State}}|{{.Health}}' "$s" 2>/dev/null | head -1)
  case "$state" in
    running\|healthy|running\|) ok "$s ($state)" ;;
    running\|starting)          ko "$s : démarrage en cours ($state)" ;;
    "")                         ko "$s : conteneur absent" ;;
    *)                          ko "$s : $state" ;;
  esac
done
for s in hdfs-init kafka-init cassandra-init airflow-init; do
  code=$($DC ps -a --format '{{.ExitCode}}' "$s" 2>/dev/null | head -1)
  [ "$code" = "0" ] && ok "$s terminé (code 0)" || ko "$s : code de sortie '${code:-?}'"
done

# ------------------------------------------------------------------ 2. Kafka
title "2. Kafka : topic $TOPIC, dernier message"
KBIN=/opt/kafka/bin
desc=$(run 30 $DC exec -T kafka $KBIN/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic "$TOPIC")
parts=$(echo "$desc" | grep -c 'Partition: ')
[ "$parts" -eq 3 ] && ok "topic $TOPIC : 3 partitions" || ko "topic $TOPIC : $parts partition(s) au lieu de 3"
offs=$(run 30 $DC exec -T kafka $KBIN/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$TOPIC" --time -1)
total=0
while IFS=: read -r _ part end; do
  [ -z "${end:-}" ] && continue
  info "partition $part : offset de fin $end"; total=$((total+end))
done <<< "$offs"
[ "$total" -gt 0 ] && ok "$total messages écrits depuis la création du topic" || ko "aucun message dans $TOPIC"
last=""
while IFS=: read -r _ part end; do
  [ -z "${end:-}" ] || [ "$end" -le 0 ] && continue
  last=$(run 20 $DC exec -T kafka $KBIN/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
          --topic "$TOPIC" --partition "$part" --offset $((end-1)) --max-messages 1 --timeout-ms 8000)
  [ -n "$last" ] && break
done <<< "$offs"
[ -n "$last" ] && ok "dernier message : ${last:0:200}" || ko "impossible de lire le dernier message"

# ------------------------------------------------------------------ 3. lignes par zone
title "3. Lakehouse Iceberg : lignes par zone (Spark Thrift Server)"
if [ "$QUICK" = 1 ]; then
  info "--quick : comptages ignorés"
else
  SQL="SELECT 'bronze.yellow_trips_raw' AS tbl, COUNT(*) AS n FROM bronze.yellow_trips_raw
UNION ALL SELECT 'bronze.trip_events_raw', COUNT(*) FROM bronze.trip_events_raw
UNION ALL SELECT 'silver.yellow_trips', COUNT(*) FROM silver.yellow_trips
UNION ALL SELECT 'silver.trip_quarantine', COUNT(*) FROM silver.trip_quarantine
UNION ALL SELECT 'silver.trip_events', COUNT(*) FROM silver.trip_events
UNION ALL SELECT 'gold.fait_course', COUNT(*) FROM gold.fait_course
UNION ALL SELECT 'gold.ref_historique_demande', COUNT(*) FROM gold.ref_historique_demande
UNION ALL SELECT 'gold.indicateurs_temps_reel', COUNT(*) FROM gold.indicateurs_temps_reel"
  out=$(run 90 $DC exec -T spark-thrift /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 -n verify \
        --silent=true --outputformat=csv2 --showHeader=false -e "$SQL")
  if [ -z "$out" ]; then ko "aucune réponse du Thrift Server"
  else
    while IFS=, read -r tbl n; do
      [[ "$n" =~ ^[0-9]+$ ]] || continue
      if [ "$n" -gt 0 ]; then ok "$(printf '%-30s %12s lignes' "$tbl" "$n")"
      elif [ "$tbl" = "silver.trip_quarantine" ]; then info "$(printf '%-30s %12s lignes (aucun rejet)' "$tbl" "$n")"
      else ko "$(printf '%-30s %12s lignes (vide)' "$tbl" "$n")"; fi
    done <<< "$out"
  fi
fi

# ------------------------------------------------------------------ 4. Airflow
title "4. Airflow : derniers runs"
for dag in datapulse_daily supervision_streaming; do
  runs=$(run 60 $DC exec -T airflow-scheduler airflow dags list-runs -d "$dag" -o plain | head -4)
  if [ -z "$runs" ]; then ko "$dag : aucun run (DAG en pause ? jamais lancé ?)"; continue; fi
  echo "$runs" | sed 's/^/         /'
  if echo "$runs" | grep -q ' success '; then ok "$dag : au moins un run réussi parmi les derniers"
  else ko "$dag : aucun run réussi récent"; fi
done

# ------------------------------------------------------------------ 5. fraîcheur
title "5. Fraîcheur de la restitution (pipeline_heartbeat, horloge réelle)"
if fr=$(run 40 $DC exec -T airflow-scheduler python /opt/ingestion/freshness.py \
          --job streaming_indicators --max-age-minutes 5 2>&1); then ok "$(echo "${fr#OK}" | sed "s/^ *//")"
else ko "${fr:-streaming_indicators : échec ou périmé}"; fi
cql=$(run 30 $DC exec -T cassandra cqlsh -e \
  "SELECT job_name, written_at, rows_written FROM datapulse.pipeline_heartbeat;")
[ -n "$cql" ] && echo "$cql" | sed 's/^/         /' || ko "cqlsh : pipeline_heartbeat illisible"
for t in demand_zone_current duration_zone_current demand_heatmap top_zones_month speed_zone_hour; do
  n=$(run 30 $DC exec -T cassandra cqlsh -e "SELECT COUNT(*) FROM datapulse.$t;" | grep -E '^ *[0-9]+ *$' | tr -d ' ')
  [ "${n:-0}" -gt 0 ] && ok "cassandra datapulse.$t : $n lignes" || ko "cassandra datapulse.$t : vide"
done

# ------------------------------------------------------------------ 6. accès
title "6. Accès HTTPS (point d'entrée unique)"
BASE="${VERIFY_BASE_URL:-}"
if [ -n "$BASE" ]; then
  for path in /grafana/api/health /api/health; do
    code=$(curl -ks -o /dev/null -m 10 -w '%{http_code}' "$BASE$path")
    [ "$code" = "200" ] && ok "$BASE$path -> $code" || ko "$BASE$path -> $code"
  done
else
  info "VERIFY_BASE_URL non défini (ex. https://datapulse.example.org) : test d'accès ignoré"
fi

dur=$((SECONDS-START))
title "Résultat"
printf '  durée : %d s (objectif : < 120 s)\n' "$dur"
[ "$dur" -le 120 ] || { ko "durée supérieure à 2 minutes"; }
if [ "$FAILS" -eq 0 ]; then printf '  \033[32mPLATEFORME OK\033[0m\n'; exit 0
else printf '  \033[31m%d vérification(s) en échec\033[0m\n' "$FAILS"; exit 1; fi
