#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

echo "[init-dbs] Applying Postgres DDL..."
docker compose -f docker/docker-compose.yml exec -T postgres \
    psql -U crime_admin -d crime_analytics -f /docker-entrypoint-initdb.d/01_postgres_init.sql

echo "[init-dbs] Running Mongo setup..."
docker compose -f docker/docker-compose.yml run --rm mongo-init || true

echo "[init-dbs] Done."
