#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose -f docker/docker-compose.yml exec -T crime-storm-runner \
    python -m storm.runner
