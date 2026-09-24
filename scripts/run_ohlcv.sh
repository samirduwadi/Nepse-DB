#!/bin/bash
# Build floorsheet-derived OHLCV + merged ohlcv_daily (step 5C). Resumable;
# run detached for full builds:
#   setsid nohup scripts/run_ohlcv.sh >/dev/null 2>&1 &
export PATH="$HOME/.local/bin:$PATH" UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse" POLARS_MAX_THREADS=2
cd "$(dirname "$0")/.." || exit 2
uv run nepse build-ohlcv "$@" >> logs/ohlcv.log 2>&1
echo "$(date -u +%FT%TZ) exit=$?" >> logs/ohlcv.log
