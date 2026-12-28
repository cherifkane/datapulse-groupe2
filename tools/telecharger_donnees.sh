#!/usr/bin/env bash
# À lancer À LA MAISON : télécharge dans data/serveur/ (ignoré par Git) tout ce que le serveur utilisera.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data/serveur && cd data/serveur
TLC=https://d37ci6vzurychx.cloudfront.net
get() { [ -s "$1" ] || { curl -fL --retry 4 -o "$1.part" "$2" && mv "$1.part" "$1"; }; }
for m in 01 02 03 04 05 06 07; do get "yellow_tripdata_2025-$m.parquet" "$TLC/trip-data/yellow_tripdata_2025-$m.parquet"; done
get taxi_zone_lookup.csv "$TLC/misc/taxi_zone_lookup.csv"
ls -lh