#!/usr/bin/env bash
# Creates a separate `airflow` database alongside the existing `labflow` database.
# Mounted into the Postgres container at /docker-entrypoint-initdb.d/ on first init.
set -euo pipefail
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
  CREATE DATABASE airflow;
  GRANT ALL PRIVILEGES ON DATABASE airflow TO ${POSTGRES_USER};
EOSQL
