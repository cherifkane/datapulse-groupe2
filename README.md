# DataPulse – Groupe 2 – Thème T1 (Mobilité urbaine, NYC TLC)

Plateforme Big Data de bout en bout : ingestion batch et temps réel, lakehouse Iceberg
(bronze, silver, gold), traitements Spark, restitution Cassandra, orchestration Airflow,
tableau de bord Grafana.

Master 2 Génie Logiciel · Université Assane Seck de Ziguinchor · 2025-2026

## Membres
- Mouhamad Nassour Cherif KANE (intégration)
- Dieynaba SALL
- Cherif Gorgui KITAL
- Mouslimatou MBENGUE

## Installation pas à pas
Prérequis : Docker + Docker Compose, 12 Go de RAM, Java 17 et Python 3.11 (tests uniquement).

1. `git clone <dépôt> && cd datapulse-groupe2`
2. `cp .env.example .env` puis renseigner les mots de passe, `DOMAIN` et `PUBLIC_URL`.
3. Données de rejeu : `mkdir -p data/replay`, puis télécharger `yellow_tripdata_2025-07.parquet`
   dans `data/replay/` (`python ingestion/download_tlc.py --help`).
4. `docker compose up -d --build` (premier démarrage : plusieurs minutes, Internet requis
   pour les connecteurs Spark et le plugin Grafana).

4-bis. `make init-tables` : crée les tables Iceberg du streaming, puis `docker compose restart streaming`.
5. Charger l'historique : dans Airflow, activer puis lancer `datapulse_daily` avec la configuration
   `{"month": "2025-01"}`, puis les mois suivants jusqu'à `2025-06`.
6. `python dashboard/build_dashboard.py` si `dashboard/datapulse.json` est absent.
7. `./verify.sh` : état complet de la plateforme (moins de 2 minutes). `make test` : tests unitaires.

## Commandes utiles
- `make up` / `make down` : démarrer / arrêter la plateforme
- `make test` : lancer les tests (`pytest tests/`)
- `make verify` : état de la plateforme (`./verify.sh`)

## Organisation du dépôt
Voir `CONTRIBUTING.md` pour les règles de travail (branches, commits, Pull Requests).


