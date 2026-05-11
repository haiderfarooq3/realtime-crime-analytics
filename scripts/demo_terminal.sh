#!/usr/bin/env bash
# demo_terminal.sh — pacing-controlled terminal demo for screen recording.
# Runs in a fresh Terminal window invoked via osascript. Total ~5 minutes.
#
# Sections (paced for visual clarity at ~30 fps):
#   1. Architecture & Group     ~ 25 s
#   2. Service health           ~ 30 s
#   3. Streaming pipeline logs  ~ 50 s
#   4. Postgres analytics       ~ 80 s
#   5. MongoDB + Storm UI mention ~ 25 s
#   6. Hand-off to dashboard    ~ 10 s

set -u
ROOT="/Users/haider/University/Bda Lab/Project/crime_analytics"
COMPOSE="docker compose -f \"$ROOT/docker/docker-compose.yml\""

clear
big_banner() {
    local title="$1"
    echo
    echo "============================================================"
    echo "==  $title"
    echo "============================================================"
}

slow_print() {
    # Print line by line with small delay so output is visible during recording.
    while IFS= read -r line; do
        echo "$line"
        sleep 0.05
    done
}

run() {
    local cmd="$1"
    echo
    echo "$ $cmd"
    sleep 1
    eval "$cmd" 2>&1 | slow_print
}

# ---------------------------------------------------------------------------
big_banner "REAL-TIME CRIME ANALYTICS  &  INTELLIGENT ALERT SYSTEM"
echo
echo "  Course   : CS4109  -  Fundamentals of Big Data Analytics"
echo "  Group    : Crime Analytics"
echo "  Members  : Haider Farooq  (i221943)"
echo "             Rayyan Mohsin  (i222052)"
echo "             Moeen Tariq    (i221909)"
echo "  Date     : $(date '+%Y-%m-%d  %H:%M:%S')"
echo
echo "  Lambda Architecture:"
echo "    Batch  Layer  ->  Apache Spark 3.5  +  PySpark MLlib  (K-Means k=10)"
echo "    Speed  Layer  ->  Kafka 3.7  ->  Python Storm topology  (6 bolts)"
echo "    Serving Layer ->  PostgreSQL 15  +  MongoDB 6  +  Next.js 14 dashboard"
echo
sleep 12

# ---------------------------------------------------------------------------
big_banner "SECTION 1 / 5  -  SERVICE HEALTH (12 containers)"
run "$COMPOSE ps --format 'table {{.Service}}\t{{.Status}}' | head -20"
sleep 4
run "docker ps --format 'table {{.Names}}\t{{.Image}}\t{{.Status}}' | head -15"
sleep 6

# ---------------------------------------------------------------------------
big_banner "SECTION 2 / 5  -  STREAMING PIPELINE  (Kafka producer + Storm)"
echo
echo "  >> Kafka producer streams Chicago crime events to topic 'crime_events'"
sleep 2
run "$COMPOSE logs --tail=8 crime-kafka-producer 2>&1 | tail -8"
sleep 4
echo
echo "  >> Storm topology consumes events, applies sliding window,"
echo "     detects anomalies, writes alerts to PostgreSQL + MongoDB."
sleep 2
run "$COMPOSE logs --tail=15 crime-storm-runner 2>&1 | grep -E 'AlertBolt|WindowBolt|AnomalyBolt' | tail -10"
sleep 6

# ---------------------------------------------------------------------------
big_banner "SECTION 3 / 5  -  REAL-TIME ALERTS  (Postgres + Mongo)"
PGCMD="docker compose -f \"$ROOT/docker/docker-compose.yml\" exec -T postgres psql -U crime_admin -d crime_analytics -c"
echo
echo "  >> PostgreSQL alerts table:"
sleep 1
run "$PGCMD \"SELECT id, district, severity, event_count, threshold, alert_timestamp FROM alerts ORDER BY id DESC LIMIT 8;\""
sleep 4
echo
echo "  >> Severity distribution:"
sleep 1
run "$PGCMD \"SELECT severity, COUNT(*) AS alerts, COUNT(DISTINCT district) AS districts FROM alerts GROUP BY severity ORDER BY 2 DESC;\""
sleep 4
echo
echo "  >> MongoDB alert_logs collection:"
sleep 1
run "$COMPOSE exec -T mongo mongosh --quiet crime_analytics --eval 'print(\"alert_logs total: \" + db.alert_logs.countDocuments())'"
run "$COMPOSE exec -T mongo mongosh --quiet crime_analytics --eval 'db.alert_logs.find({},{_id:0,district:1,severity:1,event_count:1,timestamp:1}).sort({timestamp:-1}).limit(3).toArray()' 2>&1 | head -30"
sleep 6

# ---------------------------------------------------------------------------
big_banner "SECTION 4 / 5  -  BATCH ANALYTICS  (Apache Spark)"
echo
echo "  >> Analytics tables populated by Spark batch job:"
sleep 1
run "$PGCMD \"SELECT 'crime_trends' AS tbl, count(*) AS rows FROM crime_trends UNION ALL SELECT 'arrest_rates', count(*) FROM arrest_rates UNION ALL SELECT 'violence_summary', count(*) FROM violence_summary UNION ALL SELECT 'sex_offender_density', count(*) FROM sex_offender_density UNION ALL SELECT 'hotspots', count(*) FROM hotspots UNION ALL SELECT 'correlations', count(*) FROM correlations UNION ALL SELECT 'alerts', count(*) FROM alerts ORDER BY tbl;\""
sleep 5
echo
echo "  >> Top crime trends by hour-of-day:"
sleep 1
run "$PGCMD \"SELECT dimension, dimension_value, crime_count FROM crime_trends WHERE dimension='hour' ORDER BY crime_count DESC LIMIT 6;\""
sleep 4
echo
echo "  >> K-Means hotspot centroids (k=10, silhouette = 0.56):"
sleep 1
run "$PGCMD \"SELECT cluster_id, ROUND(centroid_lat::numeric,4) AS lat, ROUND(centroid_lon::numeric,4) AS lon, crime_count, top_crime_type FROM hotspots ORDER BY crime_count DESC LIMIT 10;\""
sleep 5
echo
echo "  >> Cross-dataset correlations (Pearson r):"
sleep 1
run "$PGCMD \"SELECT correlation_name, group_by, ROUND(pearson_r::numeric,4) AS pearson_r FROM correlations WHERE pearson_r IS NOT NULL ORDER BY ABS(pearson_r) DESC LIMIT 5;\""
sleep 6

# ---------------------------------------------------------------------------
big_banner "SECTION 5 / 5  -  DASHBOARD HAND-OFF"
echo
echo "  >> Health endpoint shows all DBs reachable:"
sleep 1
run "curl -s http://localhost:3000/api/health"
sleep 2
echo
echo "  >> KPIs endpoint summary:"
sleep 1
run "curl -s http://localhost:3000/api/kpis"
sleep 4
echo
echo "  >> Switching to Next.js dashboard at http://localhost:3000 ..."
echo
sleep 3

# ---------------------------------------------------------------------------
big_banner "DEMO TERMINAL SECTION COMPLETE  -  Now showing dashboard"
echo
sleep 5
