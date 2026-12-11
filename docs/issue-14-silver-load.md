# Nettoyage Silver et chargement idempotent

- **Assignee proposé :** Xavier
- **Milestone :** S2
- **Dépend de :** T01, T03, T04

clean_join applique mappings, écrit Parquet par run_id; load_postgres via JDBC.

## Critères d’acceptation

- [ ] OMS traverse vers Parquet/Postgres; rejouer run ne duplique pas; contrat respecté.


