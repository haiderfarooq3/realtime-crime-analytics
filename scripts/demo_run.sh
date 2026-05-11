#!/usr/bin/env bash
# demo_run.sh — orchestrates an end-to-end demo of the crime analytics stack.
# Designed to run while a screen recorder captures the screen.
# Each section is preceded by a banner so frame-by-frame review can verify what's shown.
#
# Usage: bash scripts/demo_run.sh
# Prereq: docker compose stack is already running (`make up`) and healthy.

set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
COMPOSE="docker compose -f $ROOT/docker/docker-compose.yml"

banner() {
    local title="$1"
    echo
    echo "============================================================"
    echo "==  $title"
    echo "============================================================"
    sleep 1
}

run() {
    local cmd="$1"
    echo "$ $cmd"
    eval "$cmd" 2>&1 | head -40
}

# ---------------------------------------------------------------------------
banner "SECTION 1 / 6  —  ARCHITECTURE & DEPLOYMENT"
echo
echo "  Group: Crime Analytics  (CS4109 — FAST NUCES)"
echo "  Members: Haider Farooq i221943, Rayyan Mohsin i222052, Moeen Tariq i221909"
echo "  Date: $(date '+%Y-%m-%d %H:%M:%S')"
echo
echo "  Lambda Architecture:"
echo "    Batch  Layer  →  Apache Spark 3.5  +  PySpark MLlib  (K-Means k=10)"
echo "    Speed  Layer  →  Kafka 3.7  →  Python Storm topology  (6 bolts)"
echo "    Serving Layer →  PostgreSQL 15 + MongoDB 6 + Next.js 14 dashboard"
echo

# ---------------------------------------------------------------------------
banner "SECTION 2 / 6  —  SERVICE HEALTH"
run "$COMPOSE ps"
echo
run "docker ps --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}' | head -20"

# ---------------------------------------------------------------------------
banner "SECTION 3 / 6  —  BATCH LAYER (SPARK)"
echo "  Running spark/run_batch.py inside the spark-master container..."
echo
run "$COMPOSE exec -T spark-master spark-submit --master local[2] /app/spark/run_batch.py 2>&1 | tail -40"

# ---------------------------------------------------------------------------
banner "SECTION 4 / 6  —  POSTGRES BATCH RESULTS"
echo "  Querying analytics tables populated by the Spark job..."
echo
PGCMD="$COMPOSE exec -T postgres psql -U crime_admin -d crime_analytics -c"
run "$PGCMD \"SELECT dimension, dimension_value, crime_count FROM crime_trends ORDER BY crime_count DESC LIMIT 10;\""
echo
run "$PGCMD \"SELECT cluster_id, ROUND(centroid_lat::numeric,4) AS lat, ROUND(centroid_lon::numeric,4) AS lon, crime_count, top_crime_type FROM hotspots ORDER BY crime_count DESC LIMIT 10;\""
echo
run "$PGCMD \"SELECT group_by, group_value, total_crimes, total_arrests, ROUND(arrest_rate::numeric,3) AS rate FROM arrest_rates ORDER BY arrest_rate DESC LIMIT 10;\""

# ---------------------------------------------------------------------------
banner "SECTION 5 / 6  —  STREAMING (KAFKA + STORM)"
echo "  Tailing Kafka producer + Storm runner logs (last 25 lines each)..."
echo
run "$COMPOSE logs --tail=25 crime-kafka-producer 2>&1 | tail -25"
echo
run "$COMPOSE logs --tail=25 crime-storm-runner 2>&1 | tail -25"
echo
echo "  Real-time alerts in PostgreSQL:"
run "$PGCMD \"SELECT id, district, severity, event_count, threshold, alert_timestamp FROM alerts ORDER BY alert_timestamp DESC LIMIT 5;\""
echo
echo "  Real-time alerts in MongoDB:"
run "$COMPOSE exec -T mongo mongosh --quiet crime_analytics --eval 'db.alert_logs.find({},{_id:0,district:1,severity:1,event_count:1,timestamp:1}).sort({timestamp:-1}).limit(5).toArray()'"

# ---------------------------------------------------------------------------
banner "SECTION 6 / 6  —  DASHBOARD"
echo "  Next.js dashboard reachable at http://localhost:3000"
echo "  Pages:"
echo "    /          → KPI overview + live alerts"
echo "    /alerts    → real-time alert feed"
echo "    /trends    → crime trends (year/month/dow/hour)"
echo "    /hotspots  → K-Means centroids on a map"
echo "    /arrests   → arrest rates by type / district / race"
echo "    /violence  → gunshot proportion + top communities"
echo "    /offenders → sex offender density per police district"
echo "    /correlations → cross-dataset Pearson r"
echo
run "curl -s http://localhost:3000/api/health | head -c 400"
echo

# ---------------------------------------------------------------------------
banner "DEMO COMPLETE"
echo "  Project: Real-Time Crime Analytics & Intelligent Alert System"
echo "  Course:  CS4109 — Fundamentals of Big Data Analytics"
echo "  Group:   Haider Farooq · Rayyan Mohsin · Moeen Tariq"
echo
