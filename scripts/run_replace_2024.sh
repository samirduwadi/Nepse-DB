#!/bin/bash
# Replace HF 2024 days with real-ID sources (step 4K). Resumable; run detached:
#   setsid nohup scripts/run_replace_2024.sh >/dev/null 2>&1 &
# Only run when the ShareHub/nepsetrading downloads for the range are done
# (check logs/sharehub_2024.log and logs/nepsetrading.log).
export PATH="$HOME/.local/bin:$PATH" UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse" POLARS_MAX_THREADS=2
cd "$(dirname "$0")/.." || exit 2
uv run nepse replace-2024 --from 2024-01-01 --to 2024-12-31 --workers 2 >> logs/replace_2024.log 2>&1
echo "$(date -u +%FT%TZ) exit=$?" >> logs/replace_2024.log
