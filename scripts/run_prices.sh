#!/bin/bash
# Raw price backfill: ShareHub (primary), GitHub (backup, SHA-pinned),
# nepsetrading (adjusted + unadjusted). ShareHub runs first; github and
# nepsetrading run in parallel (different sites). Logs to logs/prices.log.
# Launched by hand (long run); resumable via each source's manifest.
export PATH="$HOME/.local/bin:$PATH"
export UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse"
export POLARS_MAX_THREADS=2
cd "$(dirname "$0")/.." || exit 2
LOG=logs/prices.log
# shellcheck disable=SC2064
trap "echo \"$(date -u +%FT%TZ) prices: stopping parallel children\"" TERM INT

uv run python -m nepse.sources.sharehub_prices --workers 2 --rate 10 >> "$LOG" 2>&1 &
SH_PID=$!
wait $SH_PID
echo "$(date -u +%FT%TZ) sharehub_prices exit=$?" >> "$LOG"

uv run python -m nepse.sources.github_prices --workers 2 --rate 5 >> "$LOG" 2>&1 &
GH_PID=$!
uv run python -m nepse.sources.nepsetrading_prices --workers 2 --rate 5 >> "$LOG" 2>&1 &
NT_PID=$!
wait $GH_PID; echo "$(date -u +%FT%TZ) github_prices exit=$?" >> "$LOG"
wait $NT_PID; echo "$(date -u +%FT%TZ) nepsetrading_prices exit=$?" >> "$LOG"
