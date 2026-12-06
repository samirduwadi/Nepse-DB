#!/bin/bash
# Fundamentals raw backfill: yonepse (static JSON, seeds the symbol list),
# then nepsealpha and merolagani_company in parallel (different sites).
# Resumable via per-source manifests. Logs to logs/fundamentals.log.
# Launched by hand (long run).
export PATH="$HOME/.local/bin:$PATH"
export UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse"
export POLARS_MAX_THREADS=2
cd "$(dirname "$0")/.." || exit 2
LOG=logs/fundamentals.log
# REFRESH_BEFORE=YYYY-MM-DD refetches symbols last fetched before that date.
REFRESH_ARGS=()
[ -n "$REFRESH_BEFORE" ] && REFRESH_ARGS=(--refresh-before "$REFRESH_BEFORE")

uv run python -m nepse.sources.yonepse >> "$LOG" 2>&1
echo "$(date -u +%FT%TZ) yonepse exit=$?" >> "$LOG"

uv run python -m nepse.sources.nepsealpha --workers 1 --rate 1 "${REFRESH_ARGS[@]}" >> "$LOG" 2>&1 &
NA_PID=$!
uv run python -m nepse.sources.merolagani_company --workers 4 --rate 4 "${REFRESH_ARGS[@]}" >> "$LOG" 2>&1 &
ML_PID=$!
wait $NA_PID; echo "$(date -u +%FT%TZ) nepsealpha exit=$?" >> "$LOG"
wait $ML_PID; echo "$(date -u +%FT%TZ) merolagani_company exit=$?" >> "$LOG"
