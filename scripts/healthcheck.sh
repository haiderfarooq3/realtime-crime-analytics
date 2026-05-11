#!/usr/bin/env bash
set -uo pipefail
cd "$(dirname "$0")/.."

ok=0; fail=0

probe() {
    local name=$1; shift
    if "$@" >/dev/null 2>&1; then
        echo "[OK] $name"
        ok=$((ok + 1))
    else
        echo "[FAIL] $name"
        fail=$((fail + 1))
    fi
}

probe Postgres  docker compose -f docker/docker-compose.yml exec -T postgres pg_isready -U crime_admin
probe Mongo     docker compose -f docker/docker-compose.yml exec -T mongo mongosh --quiet --eval "db.runCommand('ping').ok"
probe Kafka     docker compose -f docker/docker-compose.yml exec -T kafka kafka-topics.sh --bootstrap-server localhost:9092 --list
probe StormUI   curl -sf http://localhost:8088 -o /dev/null
probe SparkUI   curl -sf http://localhost:8080 -o /dev/null
probe Dashboard curl -sf http://localhost:3000 -o /dev/null

echo
echo "Summary: $ok ok / $fail failed"
[ "$fail" -eq 0 ]
