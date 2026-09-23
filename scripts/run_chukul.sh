#!/bin/bash
# Supervisor for the Chukul backfill: restarts on RSS-guard trips (exit 75).
# Any other exit code (0 = range complete, else error) stops the loop.
export PATH="$HOME/.local/bin:$PATH"
export UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse"
export POLARS_MAX_THREADS=2
cd "$(dirname "$0")/.." || exit 2
while true; do
  uv run python -m nepse.sources.chukul \
    --from 2022-01-25 --to 2023-12-31 \
    --workers 2 --rate 0.95 --rss-every 10 --rss-limit-mb 800 \
    >> logs/chukul.log 2>&1
  code=$?
  echo "$(date -u +%FT%TZ) supervisor: exit=$code" >> logs/chukul.log
  if [ "$code" -ne 75 ]; then
    echo "$(date -u +%FT%TZ) supervisor: exit $code, not restarting" >> logs/chukul.log
    exit "$code"
  fi
  echo "$(date -u +%FT%TZ) supervisor: RSS guard tripped, restarting in 10s" >> logs/chukul.log
  sleep 10
done
