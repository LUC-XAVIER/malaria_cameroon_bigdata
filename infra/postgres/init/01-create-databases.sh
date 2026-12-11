#!/usr/bin/env bash
set -euo pipefail

psql --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  --set=airflow_db="$AIRFLOW_DB" \
  --set=airflow_user="$AIRFLOW_DB_USER" \
  --set=airflow_password="$AIRFLOW_DB_PASSWORD" \
  --set=platform_db="$PLATFORM_DB" \
  --set=platform_user="$PLATFORM_DB_USER" \
  --set=platform_password="$PLATFORM_DB_PASSWORD" \
  --set=superset_db="$SUPERSET_DB" \
  --set=superset_user="$SUPERSET_DB_USER" \
  --set=superset_password="$SUPERSET_DB_PASSWORD" <<'SQL'
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'airflow_user', :'airflow_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'airflow_user') \gexec
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'platform_user', :'platform_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'platform_user') \gexec
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'superset_user', :'superset_password')
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'superset_user') \gexec

SELECT format('CREATE DATABASE %I OWNER %I', :'airflow_db', :'airflow_user')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'airflow_db') \gexec
SELECT format('CREATE DATABASE %I OWNER %I', :'platform_db', :'platform_user')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'platform_db') \gexec
SELECT format('CREATE DATABASE %I OWNER %I', :'superset_db', :'superset_user')
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'superset_db') \gexec
SQL
