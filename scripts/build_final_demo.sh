#!/usr/bin/env bash
# build_final_demo.sh — produces the final 5-8 minute submission video.
#
# Inputs:
#   demo/demo.mov                     — raw 11:20 screen recording
#   demo/dash_shots/*.png             — 8 high-quality dashboard screenshots
#
# Output:
#   demo/demo_final.mp4               — concatenated submission video

set -uo pipefail

ROOT="/Users/haider/University/Bda Lab/Project/crime_analytics"
DEMO="$ROOT/demo"
RAW="$DEMO/demo.mov"
SHOTS="$DEMO/dash_shots"
OUT="$DEMO/demo_final.mp4"
WORK="$DEMO/work"
mkdir -p "$WORK"
rm -f "$WORK"/*.mp4 "$WORK"/*.txt 2>/dev/null

if [ ! -f "$RAW" ]; then
    echo "ERROR: $RAW missing"
    exit 1
fi

# 1. Terminal section — trim 0:00 – 2:30 from raw (good content)
echo "[1/4] Trimming terminal section (0:00 – 2:30) ..."
ffmpeg -y -i "$RAW" -ss 0 -t 150 -c:v libx264 -pix_fmt yuv420p \
    -preset veryfast -crf 23 -movflags +faststart \
    -vf "scale=1920:-2,fps=24" \
    "$WORK/01_terminal.mp4" 2>&1 | tail -5

# 2. Dashboard slideshow — 8 pages × 22 sec each = 176 sec (~2:56)
echo "[2/4] Building dashboard slideshow ..."
PAGES=(
    "kpi_overview"
    "alerts"
    "trends"
    "hotspots"
    "arrests"
    "violence"
    "offenders"
    "correlations"
)
LABELS=(
    "Command Overview"
    "Real-Time Alerts (Storm-driven)"
    "Crime Trends (year/month/dow/hour)"
    "K-Means Hotspots (k=10, silhouette=0.56)"
    "Arrest Rates by Type / District / Race"
    "Violence & Gunshot Analysis"
    "Sex Offender Density per District"
    "Cross-Dataset Pearson r Correlations"
)

# Build per-page clip with title bar overlay
for i in "${!PAGES[@]}"; do
    page="${PAGES[$i]}"
    label="${LABELS[$i]}"
    src="$SHOTS/${page}.png"
    out="$WORK/02_dash_$(printf '%02d' "$i")_${page}.mp4"
    echo "  • $page ($label)"
    # Hold the screenshot for 22 seconds, scale to 1920x1200 (matches PNG aspect)
    ffmpeg -y -loop 1 -i "$src" -t 22 \
        -vf "scale=1920:-2,fps=24" \
        -c:v libx264 -pix_fmt yuv420p -preset veryfast -crf 23 \
        -movflags +faststart \
        "$out" 2>&1 | tail -3
done

# 2b. Build per-section title cards using a generated solid frame and minimal text
# Title cards via simple PNG generation through ImageMagick or sip-based fallback omitted —
# we'll just rely on the dashboard's own page titles being clearly visible in each clip.

# 3. Build concat list and merge
echo "[3/4] Concatenating segments ..."
LIST="$WORK/concat.txt"
printf "file '%s'\n" "$WORK/01_terminal.mp4" > "$LIST"
for f in "$WORK"/02_dash_*.mp4; do
    printf "file '%s'\n" "$f" >> "$LIST"
done

ffmpeg -y -f concat -safe 0 -i "$LIST" \
    -c:v libx264 -pix_fmt yuv420p -preset veryfast -crf 23 \
    -movflags +faststart -r 24 \
    "$OUT" 2>&1 | tail -5

# 4. Report
echo "[4/4] Final video metadata:"
ffprobe -v error -show_entries format=duration,size -of default=noprint_wrappers=1 "$OUT" 2>&1
ls -la "$OUT"
echo
echo "DONE: $OUT"
