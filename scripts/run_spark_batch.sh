#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Run inside the spark-master container.
# The whole project root is mounted at /app, so all paths use /app/...
docker compose -f docker/docker-compose.yml exec -T --user root spark-master \
    spark-submit \
        --master spark://spark-master:7077 \
        --packages org.postgresql:postgresql:42.7.3,org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 \
        --conf spark.sql.session.timeZone=America/Chicago \
        --conf spark.executorEnv.PYTHONPATH=/app \
        --conf spark.driverEnv.PYTHONPATH=/app \
        /app/spark/run_batch.py \
        --config /app/config/config.yaml
