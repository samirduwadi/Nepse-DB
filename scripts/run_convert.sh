#!/bin/bash
# Convert all clean floorsheet days to VARCHAR brokers + as-traded symbols (step 4H).
# Resumable and idempotent; run detached:
#   setsid nohup scripts/run_convert.sh >/dev/null 2>&1 &
# Only run when no download may write the same days (ML refetch, chukul/sharehub
# merges). Converts everything, including the deferred ranges.
export PATH="$HOME/.local/bin:$PATH" UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse" POLARS_MAX_THREADS=2
cd "$(dirname "$0")/.." || exit 2
uv run nepse seed-history >> logs/convert.log 2>&1
uv run nepse convert-floorsheet --workers 2 >> logs/convert.log 2>&1
echo "$(date -u +%FT%TZ) exit=$?" >> logs/convert.log
