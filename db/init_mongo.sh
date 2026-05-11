#!/usr/bin/env bash
# db/init_mongo.sh
# ---------------------------------------------------------------------------
# Shell wrapper that runs mongo_setup.py inside the container or locally.
# ---------------------------------------------------------------------------
#
# HOW IT IS INVOKED
# -----------------
# Preferred approach (more flexible than JS initdb scripts):
#   The docker-compose.yml mounts this script and calls it from a one-shot
#   service that depends_on mongo (healthcheck: started).  Example service:
#
#     mongo-init:
#       image: python:3.11-slim
#       depends_on:
#         mongo:
#           condition: service_healthy
#       volumes:
#         - ./db:/app/db
#         - ./config:/app/config
#         - ./requirements.txt:/app/requirements.txt
#       working_dir: /app
#       environment:
#         - MONGO_URI=mongodb://mongo:27017
#       command: >
#         bash -c "pip install pymongo pyyaml -q && python3 db/mongo_setup.py"
#       restart: "no"
#
# Alternative (MongoDB native initdb):
#   Place a JS script in /docker-entrypoint-initdb.d/ inside the mongo image.
#   This is limited to the mongo shell JS API and cannot use pymongo natively,
#   so the Python approach above is preferred.
#
# LOCAL USAGE
# -----------
#   export MONGO_URI=mongodb://localhost:27017
#   bash db/init_mongo.sh
#
# ENVIRONMENT VARIABLES
# ---------------------
#   MONGO_URI   Full URI (default: mongodb://localhost:27017)
#   MONGO_HOST  Alternative to full URI
#   MONGO_PORT  Alternative port  (default: 27017)
#   MONGO_DB    Database name     (default: crime_analytics_db)
# ---------------------------------------------------------------------------

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

# Default URI for local dev
: "${MONGO_URI:=mongodb://localhost:27017}"

echo "=========================================="
echo "  Crime Analytics -- MongoDB Init"
echo "  URI: $MONGO_URI"
echo "  Project root: $PROJECT_ROOT"
echo "=========================================="

# Ensure pymongo is available (no-op if already installed)
if ! python3 -c "import pymongo" 2>/dev/null; then
    echo "Installing pymongo..."
    pip install --quiet pymongo pyyaml
fi

cd "$PROJECT_ROOT"
python3 db/mongo_setup.py

echo ""
echo "init_mongo.sh finished successfully."
