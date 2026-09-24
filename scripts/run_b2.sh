#!/bin/bash
# Upload the floorsheet to B2 as monthly Parquet (step 5). Resumable; run detached:
#   setsid nohup scripts/run_b2.sh >/dev/null 2>&1 < /dev/null &
export PATH="$HOME/.local/bin:$PATH" UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse"
cd "$(dirname "$0")/.." || exit 2
uv run python -m nepse.b2 "$@" >> logs/b2.log 2>&1
echo "$(date -u +%FT%TZ) exit=$?" >> logs/b2.log
