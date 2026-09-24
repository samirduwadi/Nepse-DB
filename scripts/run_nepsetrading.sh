#!/bin/bash
# Supervisor for the nepsetrading backfill (Sep-Dec 2024 trade_time +
# cross-check): restarts on RSS-guard trips (exit 75).
# Any other exit code (0 = range complete, else error) stops the loop.
export PATH="$HOME/.local/bin:$PATH"
export UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse"
export POLARS_MAX_THREADS=2
cd "$(dirname "$0")/.." || exit 2
while true; do
  uv run python -m nepse.sources.nepsetrading \
    --from 2024-09-02 --to 2024-12-31 \
    --include-complete --order date --rate 8 --workers 2 --page-workers 4 --rss-every 10 --rss-limit-mb 800 \
    >> logs/nepsetrading.log 2>&1
  code=$?
  echo "$(date -u +%FT%TZ) supervisor: exit=$code" >> logs/nepsetrading.log
  if [ "$code" -ne 75 ]; then
    echo "$(date -u +%FT%TZ) supervisor: exit $code, not restarting" >> logs/nepsetrading.log
    exit "$code"
  fi
  echo "$(date -u +%FT%TZ) supervisor: RSS guard tripped, restarting in 10s" >> logs/nepsetrading.log
  sleep 10
done
