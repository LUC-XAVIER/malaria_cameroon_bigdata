# Tickets GitHub · Malaria Big Data

Brouillons prêts à copier dans des issues GitHub. Les assignations indiquent les prénoms; les identifiants GitHub ne sont pas fournis et les tickets ne sont pas créés sur GitHub. Les dates ne sont pas inventées : les sprints du plan sont relatifs.

## Répartition proposée

| Membre | Responsabilité principale |
|---|---|
| Joan | Plateforme, Compose, PostgreSQL, Airflow, intégration, CI, démo |
| Leslie | Sources, licences, connecteurs, qualité Bronze, analyses D/G |
| Amine | Exploration socio-économique, features, analyses P/R |
| Xavier | Spark, géospatial, Silver, mappings, performance |

Le plan nomme le responsable « Luc-Xavier »; la présentation donne le nom Xavier Foning. La répartition des rôles est proposée dans le document source. Le jalon S0–S4 ne fixe pas de dates.

## Tickets

- [T01 · Valider le contrat Silver/analytics](issue-01-contrat.md) — Joan, S0
- [T02 · Créer le dépôt et les services locaux](issue-02-plateforme.md) — Joan, S0
- [T03 · Construire Spark et vérifier S3/PostgreSQL](issue-03-spark-image.md) — Xavier, S0
- [T04 · Créer schémas PostgreSQL et run context](issue-04-schemas-run.md) — Joan, S1
- [T05 · Documenter licences et accès DHS](issue-05-licences.md) — Leslie, S0
- [T06 · Explorer WHO et Malaria Atlas](issue-06-exploration-who-map.md) — Leslie, S1
- [T07 · Explorer climat, limites et ISO3](issue-07-exploration-climat.md) — Xavier, S1
- [T08 · Explorer WorldPop, WDI et DHS/MIS](issue-08-exploration-socio.md) — Amine, S1
- [T09 · Créer framework local_file/http_file](issue-09-connecteurs-fichiers.md) — Leslie, S1
- [T10 · Créer connecteur REST et manifeste](issue-10-rest-manifeste.md) — Leslie, S2
- [T11 · Automatiser MAP avec malariaAtlas](issue-11-map-r.md) — Leslie, S2
- [T12 · Implémenter qualité Bronze](issue-12-qualite-bronze.md) — Leslie, S2
- [T13 · Construire zonal_stats](issue-13-zonal.md) — Xavier, S2
- [T14 · Nettoyage Silver et chargement idempotent](issue-14-silver-load.md) — Xavier, S2
- [T15 · Orchestrer tranche WHO dans Airflow](issue-15-dag-oms.md) — Joan, S2
- [T16 · Compléter configurations YAML et mappings](issue-16-sources-mappings.md) — Xavier, S3
- [T17 · Implémenter D1/D2/G1/G2](issue-17-analyses-dg.md) — Leslie, S3
- [T18 · Créer features et modèle P1](issue-18-features-p1.md) — Amine, S2
- [T19 · Construire classifieur P2](issue-19-modele-p2.md) — Amine, S3
- [T20 · Construire analyses R1/R2](issue-20-analyses-r.md) — Amine, S3
- [T21 · Livrer tableaux de bord Superset](issue-21-superset.md) — Joan, S4
- [T22 · CI et contrôles intégration](issue-22-ci.md) — Joan, S3
- [T23 · Mesurer fiabilité et scalabilité; architecture finale](issue-23-performance.md) — Xavier, S4
- [T24 · Finaliser README, décisions et démo](issue-24-demo.md) — Joan, S4

## Points à confirmer

- Exigence Kaggle; périmètre géographique et échéances.
- La décision actuelle est MinIO pour le prototype; réévaluer si le miroir tiers épinglé n’est pas disponible ou ne convient pas à l’équipe.
- Accès DHS/MIS et disponibilités des sources.
- [Contrat de données](../data-contract.md) à valider par les quatre membres; hypothèses de coûts R1/R2.

## Relecture suggérée

Rotation du plan : Joan relit Xavier, Xavier relit Amine, Amine relit Leslie, Leslie relit Joan.


