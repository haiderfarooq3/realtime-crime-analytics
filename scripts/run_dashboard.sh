#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
echo "Dashboard available at http://localhost:3000"
docker compose -f docker/docker-compose.yml logs -f dashboard
