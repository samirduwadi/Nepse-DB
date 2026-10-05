#!/bin/bash
# Weekly NepseAlpha refresh (blocked from GitHub Actions, so it runs on the PC):
# refetch every symbol not fetched today, then upload data/raw/nepsealpha to
# B2 as state/nepsealpha.tar.gz for the weekly job. Resumable via the manifest.
# Logs to logs/nepsealpha_weekly.log. The planner launches this:
#   setsid nohup scripts/run_nepsealpha_weekly.sh >/dev/null 2>&1 < /dev/null &
export PATH="$HOME/.local/bin:$PATH"
export UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse"
export POLARS_MAX_THREADS=2
cd "$(dirname "$0")/.." || exit 2
LOG=logs/nepsealpha_weekly.log
mkdir -p logs

uv run python -m nepse.sources.nepsealpha --workers 1 --rate 1 --refresh-before "$(date +%F)" >> "$LOG" 2>&1
CODE=$?
echo "$(date -u +%FT%TZ) nepsealpha exit=$CODE" >> "$LOG"
[ "$CODE" -eq 75 ] && exec "$0"  # RSS guard: resume
uv run nepse nepsealpha-push >> "$LOG" 2>&1
echo "$(date -u +%FT%TZ) nepsealpha-push exit=$?" >> "$LOG"
