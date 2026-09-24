#!/bin/bash
# Merge raw floorsheet sources (chukul + sharehub) into clean days (step 4G).
# Resumable; run detached:
#   setsid nohup scripts/run_merge.sh >/dev/null 2>&1 &
# Only run when no other writer is active (check pgrep first).
export PATH="$HOME/.local/bin:$PATH" UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse" POLARS_MAX_THREADS=2
cd "$(dirname "$0")/.." || exit 2
uv run nepse merge-raw --sources chukul,sharehub --from 2022-01-25 --to 2023-12-31 --workers 2 >> logs/merge.log 2>&1
echo "$(date -u +%FT%TZ) exit=$?" >> logs/merge.log
