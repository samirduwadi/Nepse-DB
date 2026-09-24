#!/bin/bash
# Merge Chukul raw days into clean floorsheet (step 4D). Resumable; run detached:
#   setsid nohup scripts/run_chukul_merge.sh >/dev/null 2>&1 &
# Only run when no other writer is active (check pgrep first).
export PATH="$HOME/.local/bin:$PATH" UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse" POLARS_MAX_THREADS=2
cd "$(dirname "$0")/.." || exit 2
uv run nepse merge-chukul --from 2022-01-25 --to 2023-12-31 --workers 2 >> logs/chukul_merge.log 2>&1
echo "$(date -u +%FT%TZ) exit=$?" >> logs/chukul_merge.log
