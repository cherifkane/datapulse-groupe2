# Règles de travail

- Personne ne pousse directement sur `main`.
- Une branche par sujet : `feat/<prénom>-<sujet>` (exemple : `feat/mouhamad-socle`).
- Commits petits et fréquents, sous son propre nom, au format `type(portée): résumé`
  (exemples : `feat(kafka): création du topic trips`, `fix(spark): casse des colonnes`).
- Pull Request relue par un autre membre ; Mouhamad fusionne.
- Aucun secret dans le dépôt : `.env` est ignoré, seul `.env.example` est versionné.
- Les preuves (captures horodatées, mesures) vont dans `docs/captures/` et `docs/mesures/`,
  les fragments de rapport dans `docs/rapport/`, l'usage de l'IA dans `docs/ia_log.md`.
