#!/bin/bash
# Capture each dashboard page from a real Chrome window using window-specific screencapture.
# Charts render only in real browser, not headless.

set -uo pipefail

ROOT="/Users/haider/University/Bda Lab/Project/crime_analytics"
SHOTS="$ROOT/demo/dash_shots"

OSASCRIPT=/usr/bin/osascript
SCREENCAP=/usr/sbin/screencapture
SLEEP=/bin/sleep
LS=/bin/ls

mkdir -p "$SHOTS"
cd "$SHOTS"

# Find the Chrome window pointing at localhost
WINDOW_ID=$("$OSASCRIPT" <<'EOF'
tell application "Google Chrome"
    repeat with w in windows
        if URL of active tab of w contains "localhost" then
            return id of w
        end if
    end repeat
    return ""
end tell
EOF
)

if [ -z "$WINDOW_ID" ]; then
    echo "No Chrome window pointing at localhost — opening one"
    /usr/bin/open -na "Google Chrome" --args --new-window "http://localhost:3000/"
    "$SLEEP" 5
    WINDOW_ID=$("$OSASCRIPT" <<'EOF'
tell application "Google Chrome"
    repeat with w in windows
        if URL of active tab of w contains "localhost" then
            return id of w
        end if
    end repeat
    return ""
end tell
EOF
)
fi

echo "Chrome window ID: $WINDOW_ID"

# Position window at known size
"$OSASCRIPT" <<EOF
tell application "Google Chrome"
    set bounds of window id $WINDOW_ID to {50, 50, 1750, 1150}
end tell
EOF
"$SLEEP" 1

PAGES=(
    "kpi_overview|/"
    "alerts|/alerts"
    "trends|/trends"
    "hotspots|/hotspots"
    "arrests|/arrests"
    "violence|/violence"
    "offenders|/offenders"
    "correlations|/correlations"
)

for entry in "${PAGES[@]}"; do
    label="${entry%%|*}"
    path="${entry##*|}"
    OUT="${label}.png"
    echo "  -> $label  ($path)"
    "$OSASCRIPT" <<EOF
tell application "Google Chrome"
    activate
    set URL of active tab of window id $WINDOW_ID to "http://localhost:3000$path"
end tell
EOF
    "$SLEEP" 7   # let charts render
    # Bring Chrome to front (so its window isn't behind anything)
    "$OSASCRIPT" -e "tell application \"Google Chrome\" to activate" 2>&1 >/dev/null
    "$SLEEP" 1
    # Full-screen capture; we positioned Chrome at fixed bounds so the window will
    # consistently fill the upper-left of the screenshot.
    "$SCREENCAP" -x "$OUT"
    "$LS" -la "$OUT"
done

echo
echo "Captures saved to: $SHOTS"
"$LS" -la "$SHOTS"/*.png
