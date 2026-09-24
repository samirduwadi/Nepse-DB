#!/bin/bash
# Upload clean tables to MotherDuck (step 5). Resumable; run detached:
#   setsid nohup scripts/run_migrate.sh >/dev/null 2>&1 < /dev/null &
export PATH="$HOME/.local/bin:$PATH" UV_PROJECT_ENVIRONMENT="$HOME/.venvs/nepse"
cd "$(dirname "$0")/.." || exit 2
uv run python -m nepse.cloud "$@" >> logs/migrate.log 2>&1
echo "$(date -u +%FT%TZ) exit=$?" >> logs/migrate.log
