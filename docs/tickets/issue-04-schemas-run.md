# Créer schémas PostgreSQL et run context

- **Assignee proposé :** Joan
- **Milestone :** S1
- **Dépend de :** T02

Créer le DDL idempotent dans [02-platform-schema.sql](../../infra/postgres/schema/02-platform-schema.sql), exécuté sur PLATFORM_DB après la création des bases. Implémenter [run_context.py](../../src/common/run_context.py) pour créer un run_id UTC unique et transmettre dag_run_id/commit.

## Critères d’acceptation

- [x] DDL crée les schémas, tables et vues current; les tables historisées référencent ops.runs.
- [x] run_context crée un contexte sérialisable avec run_id, dag_run_id, commit et heure UTC.
- [x] Confirmer l’exécution sur un volume PostgreSQL neuf (vérifié sur volume neuf avec `PLATFORM_DB_USER`, idempotence et `panel_current`).


