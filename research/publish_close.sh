#!/bin/bash
# Run on .80 after the 16:16 Eastern collection. Publish the daily export; no network.
set -euo pipefail
umask 077
base=${RESEARCH_BASE:-$HOME/stocktracker-research}
history=${HISTORY_BASE:-$HOME/market-history}
cd "$(dirname "$0")/.."
date -u +%FT%TZ
exec python3 -m research.close publish --root "$base/daily" \
  --history "$history/history.sqlite" --receipt "$history/coverage.json" \
  --symbols "$base/symbols.txt" --sec "$base/sources3"
