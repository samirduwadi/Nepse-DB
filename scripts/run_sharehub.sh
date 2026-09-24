#!/bin/bash
# Supervisor for the ShareHub backfill: restarts on RSS-guard trips (exit 75).
# Any other exit code (0 = range complete, else error) stops the loop.
export PATH="$HOME/.local/bin:$PATH"
export UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse"
export POLARS_MAX_THREADS=2
cd "$(dirname "$0")/.." || exit 2
while true; do
  uv run python -m nepse.sources.sharehub \
    --from 2023-06-27 --to 2023-12-31 \
    --workers 2 --rate 14 --order gap --page-workers 6 --rss-every 10 --rss-limit-mb 800 \
    >> logs/sharehub.log 2>&1
  code=$?
  echo "$(date -u +%FT%TZ) supervisor: exit=$code" >> logs/sharehub.log
  if [ "$code" -ne 75 ]; then
    echo "$(date -u +%FT%TZ) supervisor: exit $code, not restarting" >> logs/sharehub.log
    exit "$code"
  fi
  echo "$(date -u +%FT%TZ) supervisor: RSS guard tripped, restarting in 10s" >> logs/sharehub.log
  sleep 10
done
