#!/usr/bin/env bash
# État de la plateforme du groupe 2 en moins de 2 minutes (sans Docker).
# Serveur : terminal JupyterLab. Local : docker compose exec outils ./verify.sh
cd "$(dirname "$0")" && exec timeout 120 python3 tools/verify.py "$@"
