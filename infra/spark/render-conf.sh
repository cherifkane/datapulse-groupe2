#!/bin/sh
# Génère spark-defaults.conf à partir du modèle, avec les secrets de l'environnement.
set -eu
esc() { printf '%s' "$1" | sed -e 's/[\\|&]/\\&/g'; }
sed -e "s|\${POSTGRES_USER}|$(esc "$POSTGRES_USER")|g" \
    -e "s|\${POSTGRES_PASSWORD}|$(esc "$POSTGRES_PASSWORD")|g" \
    /opt/spark-conf-template/spark-defaults.conf > "$SPARK_CONF_DIR/spark-defaults.conf"
exec "$@"
