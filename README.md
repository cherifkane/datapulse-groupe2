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
À compléter au fil du projet. Cible : `git clone` puis `cp .env.example .env`,
renseigner les valeurs, puis `docker compose up -d`. Le chargement des données
sera documenté ici.

## Commandes utiles
- `make up` / `make down` : démarrer / arrêter la plateforme
- `make test` : lancer les tests (`pytest tests/`)
- `make verify` : état de la plateforme (`./verify.sh`)

## Organisation du dépôt
Voir `CONTRIBUTING.md` pour les règles de travail (branches, commits, Pull Requests).


