#!/bin/bash
# Re-fetch truncated viking days from Merolagani (step 4C). Resumable; run detached:
#   setsid nohup scripts/run_ml_refetch.sh >/dev/null 2>&1 &
export PATH="$HOME/.local/bin:$PATH" UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse" POLARS_MAX_THREADS=2
cd "$(dirname "$0")/.." || exit 2
uv run nepse fetch-floorsheet --source merolagani --days-from-gap 2.0 \
  --exclude 2022-01-25:2023-12-31 --workers 16 >> logs/ml_refetch.log 2>&1
echo "$(date -u +%FT%TZ) exit=$?" >> logs/ml_refetch.log
