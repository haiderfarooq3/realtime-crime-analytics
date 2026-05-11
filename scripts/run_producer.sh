#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
docker compose -f docker/docker-compose.yml exec -T crime-kafka-producer \
    python /app/kafka_app/producer.py --config /app/config/config.yaml "$@"
