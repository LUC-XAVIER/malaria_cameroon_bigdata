#!/usr/bin/env bash
set -euo pipefail

# Init scripts run against POSTGRES_DB (the bootstrap database). Apply the
# platform schema explicitly to PLATFORM_DB, created by the preceding script.
psql +  --username "$POSTGRES_USER" +  --dbname "$PLATFORM_DB" +  --set ON_ERROR_STOP=1 +  --file /opt/platform-schema.sql
