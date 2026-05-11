#!/usr/bin/env bash
# package_zip.sh — bundle the project for submission per CS4109 deliverable list.
#
# Includes:
#   • Source code (spark/, kafka_app/, storm/, dashboard/, scripts/, db/)
#   • Docker setup  (docker/)
#   • Configuration (config/)
#   • Documentation (docs/, README.md, Makefile, requirements.txt)
#   • Demo recording (demo/demo.mov)
#   • PDF report    (docs/REPORT.pdf)
#   • Signed contribution statement (docs/CONTRIBUTION_STATEMENT.md)
#
# Excludes:
#   • __pycache__, *.pyc, .DS_Store
#   • node_modules / .next build artefacts
#   • Raw 70 MB CSVs — kept in MANIFEST so graders can re-download
#     (set INCLUDE_DATA=1 to include them)
#
# Usage:  bash scripts/package_zip.sh [--with-data]

set -uo pipefail

PARENT="/Users/haider/University/Bda Lab/Project"
NAME="crime_analytics_CS4109_i221943_i222052_i221909"
OUT="$PARENT/$NAME.zip"

cd "$PARENT"

# Decide whether to include raw CSVs
WITH_DATA=0
if [ "${1:-}" = "--with-data" ] || [ "${INCLUDE_DATA:-}" = "1" ]; then
    WITH_DATA=1
fi

# Rename the project directory so the zip's top-level dir matches the deliverable name
WORK="$NAME"
if [ ! -e "crime_analytics" ]; then
    echo "ERROR: crime_analytics/ not found in parent dir"
    exit 1
fi
rm -rf "$WORK"
mv "crime_analytics" "$WORK"
# We'll restore the original name in a trap below
restore_dir() { mv "$WORK" "crime_analytics" 2>/dev/null || true; }
trap restore_dir EXIT

# Build exclude list
EXCLUDES=(
    "$WORK/**/.DS_Store"
    "$WORK/**/__pycache__/*"
    "$WORK/**/*.pyc"
    "$WORK/**/node_modules/*"
    "$WORK/dashboard/.next/*"
    "$WORK/dashboard/.eslintcache"
    "$WORK/.git/*"
    "$WORK/.claude/*"
    "$WORK/demo/frames/*"
    "$WORK/demo/final_frames/*"
    "$WORK/demo/dash_shots/*"
    "$WORK/demo/work/*"
    "$WORK/demo/demo.mov"
    "$WORK/demo/demo_final.mp4"
)

if [ "$WITH_DATA" = "0" ]; then
    EXCLUDES+=(
        "$WORK/data/raw/crimes.csv"
        "$WORK/data/raw/arrests.csv"
        "$WORK/data/raw/violence.csv"
        "$WORK/data/raw/sex_offenders.csv"
        "$WORK/data/raw/police_stations.csv"
    )
    echo "Excluding raw CSVs (~70 MB) — graders run scripts/download_data.py to fetch."
    echo "Override with --with-data to include them."
fi

echo "Output: $OUT"
echo "Top-level dir inside zip: $WORK/"
rm -f "$OUT"

# Build exclusion args (zip uses -x with patterns)
EX_ARGS=()
for e in "${EXCLUDES[@]}"; do
    EX_ARGS+=("-x" "$e")
done

zip -ry "$OUT" "$WORK" "${EX_ARGS[@]}"

# trap restore_dir EXIT will rename back automatically

# Report
echo
echo "Zip created:"
ls -lh "$OUT"
echo
echo "Top-level entries:"
unzip -l "$OUT" | head -25
echo
echo "Total file count:"
unzip -l "$OUT" | tail -1
