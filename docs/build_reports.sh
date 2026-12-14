#!/bin/sh
# Build the report PDFs:  sh docs/build_reports.sh [name ...]   (needs pandoc, graphviz, Google Chrome)
# Without names it builds the Month 1 PDFs; with names (e.g. jba_data_availability_dec2026) only those.
set -e
cd "$(dirname "$0")"
CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
for d in diagrams/*.dot; do dot -Tpng -Gdpi=180 "$d" -o "${d%.dot}.png"; done
[ $# -gt 0 ] || set -- architecture_decisions_flood_event_definition month1_activity_report_nov2026
for f in "$@"; do
  pandoc "$f.md" -s --embed-resources --css report.css -o "${TMPDIR:-/tmp}/$f.html" --resource-path=.
  "$CHROME" --headless=new --disable-gpu --no-pdf-header-footer --print-to-pdf="$PWD/$f.pdf" "file://${TMPDIR:-/tmp}/$f.html" 2>/dev/null
done
