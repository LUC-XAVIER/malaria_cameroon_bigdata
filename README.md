# Malaria Big Data Platform

Plateforme locale d’ingestion, de préparation et d’analyse de données sur le paludisme au Cameroun et dans les pays de comparaison.

## Démarrage local

Prérequis : Docker Desktop avec Docker Compose v2, Git et environ 8 Go de mémoire disponibles pour Docker. Sous Windows, utilisez Docker Desktop avec WSL2.

Dans PowerShell, à la racine du dépôt :

```powershell
Copy-Item .env.example .env
# Modifiez .env et remplacez les mots de passe de démonstration.
docker compose --env-file .env config --quiet
docker compose --env-file .env up -d
docker compose ps
```

Pages locales : Airflow http://localhost:8080, Spark Master UI http://localhost:8081, Superset http://localhost:8088, console MinIO http://localhost:9001, API S3 MinIO http://localhost:9000 et PostgreSQL `localhost:5432`.

Les identifiants locaux sont dans `.env`. Changez-les avant de partager la configuration ou de rendre un service accessible hors de votre ordinateur. `.env` est ignoré par Git; les valeurs de `.env.example` sont uniquement des valeurs de démonstration.

Au premier démarrage d’un volume PostgreSQL vide, les scripts créent les bases applicatives puis les schémas et tables de la plateforme. Ces scripts ne sont pas rejoués automatiquement sur un volume déjà initialisé. Pour appliquer le schéma à une base existante, lancez : `docker compose exec postgres sh -c 'PGPASSWORD="$PLATFORM_DB_PASSWORD" psql -U "$PLATFORM_DB_USER" -d "$PLATFORM_DB" -v ON_ERROR_STOP=1 -f /opt/platform-schema.sql'`.

Arrêter sans effacer les données : `docker compose down`. Les données persistent dans des volumes Docker. N’ajoutez pas `--volumes` sauf si vous souhaitez les supprimer.

## Services inclus

| Service | Usage local | Port |
|---|---|---:|
| PostgreSQL | Bases séparées pour Airflow, Superset et la plateforme | 5432 |
| Airflow | Interface et orchestration locale avec LocalExecutor | 8080 |
| Superset | Visualisation et exploration | 8088 |
| MinIO | Stockage objet compatible S3, console incluse | 9000, 9001 |
| Spark | Cluster local (1 master + 2 workers) avec Hadoop AWS S3A, JDBC PostgreSQL et géolibs | 8081, 7077 |

Vérifier la connectivité Spark ↔ MinIO (S3A) et Spark ↔ PostgreSQL (JDBC) :

```powershell
docker compose --env-file .env exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/src/spark_jobs/verify_connectivity.py
```

Cette configuration est destinée au développement local, pas à la production.

## Note sur l’image MinIO

Le dépôt communautaire MinIO est archivé et le projet indique ne plus publier de binaires communautaires précompilés ([dépôt officiel](https://github.com/minio/minio)). Compose utilise un miroir tiers épinglé sur `RELEASE.2025-09-07T16-13-09Z` ([dappros/minio](https://hub.docker.com/r/dappros/minio)); ce n’est pas une image maintenue ni publiée par MinIO. Cette configuration convient à un prototype local. Vérifiez la provenance et les obligations de licence avant de redistribuer ou d’exposer l’image. Si le miroir n’est plus disponible, le groupe devra choisir une image maintenue ou un autre stockage compatible S3.

Pour changer l’image, modifiez `MINIO_IMAGE` dans le fichier local `.env` après avoir vérifié la provenance et le tag.

Les données sources volumineuses, fichiers locaux, secrets et fichiers `.env` ne doivent pas être ajoutés à Git. Créez un bucket `malaria-lake` dans la console MinIO; les préfixes `bronze/` et `silver/` y représenteront les zones du lake.
