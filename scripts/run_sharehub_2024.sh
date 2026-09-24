#!/bin/bash
# Supervisor for the ShareHub 2024 backfill (trade_time + cross-check of the
# HF-loaded 2024 clean days): restarts on RSS-guard trips (exit 75).
# Any other exit code (0 = range complete, else error) stops the loop.
# Queued by the planner AFTER the 2023 run (scripts/run_sharehub.sh) ends.
export PATH="$HOME/.local/bin:$PATH"
export UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse"
export POLARS_MAX_THREADS=2
cd "$(dirname "$0")/.." || exit 2
while true; do
  uv run python -m nepse.sources.sharehub \
    --from 2024-01-01 --to 2024-08-31 \
    --include-complete --order date --rate 20 --workers 2 --page-workers 8 --rss-every 10 --rss-limit-mb 800 \
    >> logs/sharehub_2024.log 2>&1
  code=$?
  echo "$(date -u +%FT%TZ) supervisor: exit=$code" >> logs/sharehub_2024.log
  if [ "$code" -ne 75 ]; then
    echo "$(date -u +%FT%TZ) supervisor: exit $code, not restarting" >> logs/sharehub_2024.log
    exit "$code"
  fi
  echo "$(date -u +%FT%TZ) supervisor: RSS guard tripped, restarting in 10s" >> logs/sharehub_2024.log
  sleep 10
done
