#!/usr/bin/env bash
# extract_frames.sh — pulls representative frames from demo.mov for visual verification.
#
# Usage: bash extract_frames.sh

set -uo pipefail

ROOT="/Users/haider/University/Bda Lab/Project/crime_analytics"
VIDEO="$ROOT/demo/demo.mov"
FRAMES="$ROOT/demo/frames"

if [ ! -f "$VIDEO" ]; then
    echo "ERROR: $VIDEO not found"
    exit 1
fi

mkdir -p "$FRAMES"
rm -f "$FRAMES"/*.png

# Get duration in seconds
DURATION=$(ffprobe -v error -show_entries format=duration -of default=nokey=1:noprint_wrappers=1 "$VIDEO" | awk '{printf "%d\n", $1}')
echo "Video duration: ${DURATION}s"

# Extract one frame every 20 seconds
for t in $(seq 5 20 "$DURATION"); do
    OUT="$FRAMES/frame_$(printf '%03d' "$t").png"
    ffmpeg -y -ss "$t" -i "$VIDEO" -frames:v 1 -q:v 2 "$OUT" 2>/dev/null
    if [ -f "$OUT" ]; then
        SIZE=$(stat -f %z "$OUT" 2>/dev/null || stat -c %s "$OUT")
        echo "  frame at ${t}s: $(basename "$OUT") (${SIZE} bytes)"
    fi
done

# Resize for inspection (optional — keep originals too)
echo
echo "Frames saved to: $FRAMES"
ls -la "$FRAMES" | head -30
