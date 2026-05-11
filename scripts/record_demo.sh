#!/usr/bin/env bash
# record_demo.sh — orchestrates a screen recording of the crime-analytics demo.
#
# Flow:
#   1. Activate Terminal in full-screen and run demo_terminal.sh (visible)
#   2. ffmpeg records the screen the whole time
#   3. After terminal finishes, switch to Chrome and walk through dashboard pages
#   4. Stop ffmpeg → demo.mov

set -uo pipefail

ROOT="/Users/haider/University/Bda Lab/Project/crime_analytics"
OUT_DIR="$ROOT/demo"
mkdir -p "$OUT_DIR"
OUT="$OUT_DIR/demo.mov"
LOG="$OUT_DIR/demo.log"

log() { echo "[$(date '+%H:%M:%S')] $*" | tee -a "$LOG"; }

log "Starting demo recording orchestration"
log "Output: $OUT"

# ---------------------------------------------------------------------------
# 1. Pre-flight: ensure stack is up
log "Stack health:"
docker compose -f "$ROOT/docker/docker-compose.yml" ps --format 'table {{.Service}}\t{{.Status}}' | tee -a "$LOG"

# ---------------------------------------------------------------------------
# 2. Pre-warm Chrome with the dashboard so it's ready
log "Pre-warming dashboard pages..."
for url in / /alerts /trends /hotspots /arrests /violence /offenders /correlations; do
    curl -s -o /dev/null -w "  %{http_code}  http://localhost:3000$url\n" "http://localhost:3000$url" | tee -a "$LOG" || true
done
# Curl-only check; full page render happens when we open in Chrome later.

# ---------------------------------------------------------------------------
# 3. Open Chrome at the dashboard so it's already loaded (we'll bring it forward later)
log "Opening Chrome to dashboard (background)..."
open -ga "Google Chrome" "http://localhost:3000/"
sleep 3

# ---------------------------------------------------------------------------
# 4. Open a new Terminal window for the demo (separate from Claude session)
log "Spawning demo terminal..."
osascript <<EOF
tell application "Terminal"
    activate
    set demoWin to do script "echo 'Preparing demo terminal...'; sleep 1"
    delay 1
    set bounds of front window to {0, 0, 1400, 900}
    delay 0.5
    activate
end tell
EOF
sleep 3

# ---------------------------------------------------------------------------
# 5. Start ffmpeg screen recording (background process)
log "Starting ffmpeg screen recording..."
ffmpeg -y -f avfoundation -framerate 24 -capture_cursor 1 -i "2" \
    -c:v libx264 -pix_fmt yuv420p -preset veryfast -crf 28 \
    -movflags +faststart \
    "$OUT" >/tmp/ffmpeg_demo.log 2>&1 &
FFMPEG_PID=$!
log "ffmpeg PID: $FFMPEG_PID"
sleep 3   # let recording warm up

# ---------------------------------------------------------------------------
# 6. Run the terminal-phase demo via osascript in the new Terminal window
log "Running demo_terminal.sh in new Terminal window..."
osascript <<EOF
tell application "Terminal"
    activate
    do script "bash '$ROOT/scripts/demo_terminal.sh'" in front window
end tell
EOF

# Wait for the terminal-phase to finish. demo_terminal.sh runs ~3 min.
# We poll for the trailing "DEMO TERMINAL SECTION COMPLETE" line by tailing
# the Terminal's transcript — easier: just sleep a fixed amount tuned to the script.
TERMINAL_PHASE_SECS=240
log "Sleeping $TERMINAL_PHASE_SECS s for terminal phase..."
sleep "$TERMINAL_PHASE_SECS"

# ---------------------------------------------------------------------------
# 7. Switch to Chrome and walk through dashboard pages
log "Switching to Chrome dashboard tour..."
PAGES=(
    "/|KPI Overview"
    "/alerts|Live Alerts"
    "/trends|Crime Trends"
    "/hotspots|K-Means Hotspots"
    "/arrests|Arrest Rates"
    "/violence|Violence Stats"
    "/offenders|Sex Offender Density"
    "/correlations|Cross-Dataset Correlations"
)

for entry in "${PAGES[@]}"; do
    path="${entry%%|*}"
    label="${entry##*|}"
    log "  -> Chrome page: $label  ($path)"
    osascript <<EOF
tell application "Google Chrome"
    activate
    set URL of active tab of front window to "http://localhost:3000$path"
end tell
EOF
    sleep 12   # let page render and viewer take it in
done

# ---------------------------------------------------------------------------
# 8. Brief outro: bring Terminal back, show wrap-up
log "Wrap-up screen..."
osascript <<EOF
tell application "Terminal"
    activate
end tell
EOF
sleep 4

# ---------------------------------------------------------------------------
# 9. Stop ffmpeg
log "Stopping ffmpeg (graceful SIGINT for proper trailer)..."
kill -INT "$FFMPEG_PID" 2>/dev/null || true
sleep 4
kill -KILL "$FFMPEG_PID" 2>/dev/null || true
wait "$FFMPEG_PID" 2>/dev/null || true

log "ffmpeg log tail:"
tail -10 /tmp/ffmpeg_demo.log | tee -a "$LOG"

log "Demo recording complete."
log "Output: $OUT"
ls -la "$OUT"
