#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose -f docker/docker-compose.yml up -d
echo "Waiting for services to become healthy..."
sleep 20
bash scripts/healthcheck.sh || echo "Some services not ready yet — give them another 30s."
