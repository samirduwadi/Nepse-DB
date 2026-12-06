#!/bin/bash
# floorsheet_daily_totals backfill: the three sources one after another
# (sharehub, nepsetrading, merolagani). Resumable; rerun to fill gaps or
# extend to today. Launched by hand (long run); daily updates reuse it.
export PATH="$HOME/.local/bin:$PATH"
export UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse"
export POLARS_MAX_THREADS=2
cd "$(dirname "$0")/.." || exit 2
TODAY="$(date +%F)"
uv run python -m nepse.sources.daily_totals \
  --source sharehub --from 2023-06-27 --to "$TODAY" --workers 4 \
  >> logs/daily_totals.log 2>&1
echo "$(date -u +%FT%TZ) sharehub exit=$?" >> logs/daily_totals.log
uv run python -m nepse.sources.daily_totals \
  --source nepsetrading --from 2024-09-02 --to "$TODAY" --workers 4 \
  >> logs/daily_totals.log 2>&1
echo "$(date -u +%FT%TZ) nepsetrading exit=$?" >> logs/daily_totals.log
uv run python -m nepse.sources.daily_totals \
  --source merolagani --from 2014-05-05 --to 2023-06-26 --workers 12 \
  >> logs/daily_totals.log 2>&1
echo "$(date -u +%FT%TZ) merolagani exit=$?" >> logs/daily_totals.log
