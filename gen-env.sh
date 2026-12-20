#!/usr/bin/env bash
# infra/gen-env.sh : crée ou recrée .env à partir de .env.example, avec des secrets aléatoires.
#   make env            crée .env s'il n'existe pas (refuse d'écraser)
#   make env-recreate   sauvegarde .env en .env.bak.<date> puis le régénère (ATTENTION : voir plus bas)
#
# Noms d'utilisateur et réglages modifiables à l'appel :
#   make env POSTGRES_USER=pg AIRFLOW_ADMIN_USER=root DOMAIN=:80 PUBLIC_URL=http://localhost COOKIE_SECURE=False
#
# test local en HTTPS (défaut ; le navigateur signalera le certificat interne de Caddy)
# make env-recreate
#
# test local en HTTP simple
# make env-recreate DOMAIN=:80 PUBLIC_URL=http://localhost COOKIE_SECURE=False
#
# autres usernames
# make env-recreate POSTGRES_USER=pg AIRFLOW_ADMIN_USER=root
#
#
# Secrets : openssl rand -hex 32 (64 caractères [0-9a-f]). Aucun caractère spécial : sûr dans un fichier .env,
# dans l'interpolation de Docker Compose ($, ", ', # interdits), dans sed (render-conf.sh), dans une URL JDBC
# et dans le JSON de create-viewer.sh. La clé Fernet d'Airflow exige du base64 « url-safe » de 32 octets.
#
# ATTENTION : changer les mots de passe d'une plateforme DÉJÀ démarrée casse l'authentification, car PostgreSQL,
# Grafana et Airflow gardent les anciens dans leurs volumes. Après env-recreate : docker compose down -v
# (supprime les données : HDFS, Cassandra, Kafka ; l'historique est à recharger).
set -euo pipefail
cd "$(dirname "$0")/.."

TEMPLATE=".env.example"; TARGET=".env"; FORCE=0
[ "${1:-}" = "--force" ] && FORCE=1
[ -f "$TEMPLATE" ] || { echo "ERREUR : $TEMPLATE introuvable (lancer depuis le dépôt)." >&2; exit 1; }
command -v openssl > /dev/null || { echo "ERREUR : openssl est requis (sudo apt install openssl)." >&2; exit 1; }

if [ -f "$TARGET" ]; then
  if [ "$FORCE" != "1" ]; then
    echo ".env existe déjà : rien n'est modifié."
    echo "Pour le régénérer (nouveaux mots de passe) : make env-recreate   (lire l'avertissement du script)."
    exit 0
  fi
  BAK="$TARGET.bak.$(date +%Y%m%d-%H%M%S)"
  cp -p "$TARGET" "$BAK"; chmod 600 "$BAK"
  echo "Ancien .env sauvegardé dans $BAK (ignoré par Git via .env.bak.* ; à supprimer ensuite)."
fi

hex()    { openssl rand -hex 32; }
fernet() { openssl rand -base64 32 | tr '+/' '-_' | tr -d '\n'; }      # 44 caractères, se termine par « = »

SECRETS=" POSTGRES_PASSWORD AIRFLOW_ADMIN_PASSWORD GRAFANA_ADMIN_PASSWORD CORRECTEUR_PASSWORD AIRFLOW_SECRET_KEY "
OVERRIDABLE=" POSTGRES_USER AIRFLOW_ADMIN_USER DOMAIN PUBLIC_URL ACME_EMAIL COOKIE_SECURE REPLAY_SPEED MIN_RATE "

tmp="$(mktemp)"; trap 'rm -f "$tmp"' EXIT
while IFS= read -r line || [ -n "$line" ]; do
  case "$line" in ''|'#'*) printf '%s\n' "$line" >> "$tmp"; continue ;; esac
  key="${line%%=*}"
  if [ "$key" = "AIRFLOW_FERNET_KEY" ]; then
    printf '%s=%s\n' "$key" "$(fernet)" >> "$tmp"
  elif [[ "$SECRETS" == *" $key "* ]]; then
    printf '%s=%s\n' "$key" "$(hex)" >> "$tmp"
  elif [[ "$OVERRIDABLE" == *" $key "* && -n "${!key:-}" ]]; then
    printf '%s=%s\n' "$key" "${!key}" >> "$tmp"
  else
    printf '%s\n' "$(printf '%s' "$line" | sed -E 's/[[:space:]]+#.*$//')" >> "$tmp"   # retire le commentaire en fin de ligne
  fi
done < "$TEMPLATE"

# Contrôles : plus de valeur d'exemple, aucun caractère qui casserait Compose.
if grep -q 'change_me' "$tmp"; then echo "ERREUR : une valeur change_me subsiste dans le modèle." >&2; exit 1; fi
if grep -E '^[A-Z_]+_(PASSWORD|SECRET_KEY)=' "$tmp" | cut -d= -f2- | grep -qvE '^[A-Za-z0-9]{32,}$'; then
  echo "ERREUR : un secret contient un caractère inattendu." >&2; exit 1
fi
if grep -vE '^\s*(#|$)' "$tmp" | grep -qE '[$"'"'"'` ]'; then
  echo "ERREUR : .env contient \$, guillemet, accent grave ou espace (interdits)." >&2; exit 1
fi

install -m 600 "$tmp" "$TARGET"
echo ".env créé (permissions 600). Valeurs visibles (secrets masqués) :"
sed -E 's/^([A-Z_]+_(PASSWORD|SECRET_KEY|FERNET_KEY))=(.{4}).*/\1=\3…(masqué)/' "$TARGET" | grep -vE '^\s*(#|$)'
echo
echo "Pour relire un mot de passe (annexe confidentielle) : grep CORRECTEUR_PASSWORD .env"
