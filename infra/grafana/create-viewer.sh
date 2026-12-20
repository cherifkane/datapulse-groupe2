#!/bin/sh
# Crée (de façon idempotente) le compte « correcteur » en lecture seule dans Grafana (rôle Viewer par défaut).
set -eu
BASE="${GRAFANA_URL:-http://grafana:3000/grafana}"
until curl -fs "$BASE/api/health" > /dev/null; do echo "attente de Grafana..."; sleep 3; done
code=$(curl -s -o /tmp/resp -w '%{http_code}' -u "admin:${GRAFANA_ADMIN_PASSWORD}" \
  -H 'Content-Type: application/json' -X POST "$BASE/api/admin/users" \
  -d "{\"name\":\"Correcteur\",\"login\":\"correcteur\",\"email\":\"correcteur@datapulse.local\",\"password\":\"${CORRECTEUR_PASSWORD}\"}")
case "$code" in
  200) echo "compte correcteur créé (Viewer)" ;;
  412) echo "compte correcteur déjà présent" ;;
  *)   echo "échec ($code) :"; cat /tmp/resp; exit 1 ;;
esac
