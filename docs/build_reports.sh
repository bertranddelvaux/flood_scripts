#!/bin/sh
# Build the Month 1 PDFs:  sh docs/build_reports.sh   (needs pandoc, graphviz, Google Chrome)
set -e
cd "$(dirname "$0")"
CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
for d in diagrams/*.dot; do dot -Tpng -Gdpi=180 "$d" -o "${d%.dot}.png"; done
for f in architecture_decisions_flood_event_definition month1_activity_report_nov2026; do
  pandoc "$f.md" -s --embed-resources --css report.css -o "${TMPDIR:-/tmp}/$f.html" --resource-path=.
  "$CHROME" --headless=new --disable-gpu --no-pdf-header-footer --print-to-pdf="$PWD/$f.pdf" "file://${TMPDIR:-/tmp}/$f.html" 2>/dev/null
done
