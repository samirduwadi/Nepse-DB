#!/bin/bash
# Build the clean fundamentals tables (companies, dividends,
# corporate_actions, fundamentals_quarterly) and print the adjustment check.
# Writes only under data/clean/{companies,dividends,corporate_actions,
# fundamentals_quarterly}/. Logs to logs/fundamentals_clean.log.
export PATH="$HOME/.local/bin:$PATH"
export UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse"
export POLARS_MAX_THREADS=2
cd "$(dirname "$0")/.." || exit 2
LOG=logs/fundamentals_clean.log

uv run python -m nepse.sources.fundamentals_clean --table all >> "$LOG" 2>&1
echo "$(date -u +%FT%TZ) fundamentals_clean exit=$?" >> "$LOG"

uv run python -m nepse.sources.fundamentals_clean --adjustment-check >> "$LOG" 2>&1
echo "$(date -u +%FT%TZ) adjustment-check exit=$?" >> "$LOG"
