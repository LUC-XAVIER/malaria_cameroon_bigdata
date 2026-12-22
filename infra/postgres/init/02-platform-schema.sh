#!/usr/bin/env bash
set -euo pipefail

# Init scripts run against POSTGRES_DB (the bootstrap database). Apply the
# platform schema explicitly to PLATFORM_DB as PLATFORM_DB_USER so the
# application role owns the ops, silver, and analytics schemas and objects.
PGPASSWORD="$PLATFORM_DB_PASSWORD" psql \
  --username "$PLATFORM_DB_USER" \
  --dbname "$PLATFORM_DB" \
  --set ON_ERROR_STOP=1 \
  --file /opt/platform-schema.sql
