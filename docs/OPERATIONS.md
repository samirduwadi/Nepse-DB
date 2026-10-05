# Operations guide

How this project is worked on day to day: agents, jobs, data layout, and hard-won rules.

## Working model
- **Claude (planner)** plans, writes task specs, assigns them to opencode agents, and **verifies** every report before it goes to the owner.
- **opencode agents** (model `opencode/muse-spark-1.3-contributor-free`) run in HERDR panes and do the building. Both were started in the project root, so they read `AGENTS.md`.
  - `builder` (pane w1:p4): owns the core pipeline (`cli.py`, storage, merges, OHLCV). It commits.
  - `sharehub` (pane w1:p3): owns the source downloaders (sharehub, nepsetrading, daily_totals, prices, fundamentals, adjust).
- Task specs and reports live in **`.tasks/`** (gitignored): `STEPxx_*.md` is a spec, `STEPxx_REPORT.md` is the agent's report.
- Only 2 agents at a time (the WSL memory limit).

### Starting an agent (HERDR)
```bash
herdr pane send-text <pane> 'cd /mnt/c/Personal/Nepse && export PATH="$HOME/.opencode/bin:$HOME/.local/bin:$PATH" && clear'
herdr pane send-keys <pane> Enter
herdr agent start <name> --kind opencode --pane <pane>
herdr agent prompt <name> "Read AGENTS.md, then read and do .tasks/STEPxx_....md"
```
- The Windows opencode on PATH is broken in WSL; always use `~/.opencode/bin/opencode`.
- The model comes from `opencode.json` in the project root (opencode v2 has no `-m` flag).
- A first prompt sent right after `agent start` is sometimes dropped. Check that the status becomes `working`.

## Long jobs (downloads/backfills)
- **Never run jobs longer than about 40 minutes from an agent's shell.** opencode kills them after about 1 hour (this happened, with no exit line logged). Agents build and smoke-test; the planner launches the full run:
  ```bash
  setsid nohup scripts/run_<job>.sh >/dev/null 2>&1 < /dev/null &
  ```
- Every job script logs to `logs/<job>.log`, is **resumable** (per-day/per-symbol manifests, appended only after the file is written), and most use a supervisor loop that restarts on exit code 75 (the RSS guard).
- **Killing jobs:** anchor the pattern (`pgrep -f '^/home/Luffy/.venvs/nepse/bin/python .*<module>'`), then `kill <pid>`. An unanchored `pkill -f '<text>'` matches the caller's own shell and kills it.
- A PC shutdown kills everything. Resume by relaunching the same script.

### Job scripts (`scripts/`)
| script | what it does | status (2026-09-24) |
|---|---|---|
| run_ml_refetch.sh | Merolagani re-fetch of the truncated viking days | done |
| run_chukul.sh | Chukul floorsheet, 2022-01-25 → 2023-06-26 | done |
| run_sharehub.sh / run_sharehub_2024.sh | ShareHub floorsheet 2023-06-27+ / 2024 Jan–Aug | done |
| run_nepsetrading.sh | nepsetrading floorsheet, Sep–Dec 2024 | done |
| run_merge.sh / run_chukul_merge.sh | union merge of raw sources into clean | done |
| run_convert.sh | dealer broker / as-traded symbol conversion | ran per range |
| run_daily_totals.sh | per-day totals (Merolagani ≤2023-06-26, ShareHub, nepsetrading) | done |
| run_prices.sh | raw OHLCV (ShareHub, GitHub, nepsetrading adjusted/unadjusted) | done |
| run_fundamentals.sh / run_fundamentals_clean.sh | raw fundamentals / clean tables | done |
| run_ohlcv.sh | clean ohlcv_daily build (step 5C) | in progress (builder) |

## Environment
- `uv` with the venv **outside** the project: `export UV_PROJECT_ENVIRONMENT=$HOME/.venvs/nepse PATH="$HOME/.local/bin:$PATH"`, then `uv run nepse …` / `uv run pytest`.
- WSL: about 7.7 GB of RAM plus an 8 GB swap (`C:\Users\hp\.wslconfig`). Every loader **streams one day or one symbol at a time**; `POLARS_MAX_THREADS=2`; DuckDB `SET memory_limit='1GB'; SET threads=2`.
- The project is on the Windows drive (`/mnt/c`), where small files are about 35× slower. Write few, large files.
- Git: the private repo `github.com/samirduwadi/Nepse-DB`. Auth goes through Windows Git Credential Manager (a repo-local `credential.helper`); there's no `gh` CLI. Commit as samirduwadi <samir.duwadi0@gmail.com>. Agents commit locally; the planner verifies, then pushes.

## Data layout
```
archives/              downloaded archives (hf/, akt8/, viking303 zip), gitignored
data/raw/<source>/…    exactly as fetched, plus manifests
data/clean/<table>/    canonical tables (docs/SCHEMA.md)
data/rejects/<table>/  rows failing validation, with a reason
logs/                  job logs
```
Clean tables so far: floorsheet (one file per day), ingest_log (part files; `nepse compact-log` merges them), brokers, symbol_history, floorsheet_daily_totals, companies, dividends, corporate_actions, fundamentals_quarterly, ohlcv_floorsheet (derived). Being built: ohlcv_daily, ohlcv_adjusted_ref, adjustment_factors, ohlcv_adjusted.

## State on B2
B2 is the store of record (step 6.1). Bundles `state/clean.tar.gz` (all of `data/clean/` except `floorsheet/`, ~60 MB) and `state/raw.tar.gz` (raw price dirs, manifests, `css.wasm`, ~42 MB) plus `state/VERSION.json`; the floorsheet stays monthly (`floorsheet/year=Y/Y-MM.parquet`).
- `uv run nepse sync-down [--dest DIR] [--force]` restores the bundles; it refuses if local covered files changed since the last sync (`data/.state_version` holds the version and MD5s). **Run it before working locally.**
- `uv run nepse sync-down --floorsheet-month YYYY-MM` splits a B2 month file into per-day clean files (existing days skipped unless `--force`).
- `uv run nepse sync-up [--init] [--force]` uploads changed bundles (ETag-verified) and bumps the version; refused unless the remote version equals the local base.
- Rule: **GitHub Actions is the only writer.** The PC syncs down before working and syncs up only when it has really changed state (the version check protects the runner's writes). Each sync uses about 3-6 B2 requests.

## Calendar
- `uv run nepse holidays [--years 2010-2027] [--source nepalstock|sharehub|all]` fills `nepse_holidays` (default: this and next year). Re-fetch the current year on each daily run, since emergency closures only appear once announced. nepalstock needs the wasm token cleaner (`wasmtime`; `css.wasm` is cached in `data/raw/nepalstock/`).
- `uv run nepse calendar-check [--from 2025-01-01] [--to today]` lists expected, missing and unexpected (data on a listed holiday) days.
- Expected days = workdays (Sun-Thu to 2026-04-09, Mon-Fri from 2026-04-10) minus holidays. **Valid from 2025-01-01 only**; earlier ranges raise `ValueError`. 2025-09-18 (reopening) is correctly not a holiday in nepalstock; sharehub wrongly lists it.
- `calendar.session_final(day)` is true only if the market-open status is `CLOSE`, `asOf` is that day and at/after 15:00.

## Source rules of thumb
- **Rate limits:** Chukul about 1 req/s per IP (429 above that). ShareHub is clean up to 20 req/s (we use 10–14). nepsetrading is clean to 12 (we use 8). Merolagani is server-bound at about 40 req/min regardless of workers; use ≤12 workers, since 16 heavy workers once coincided with an outage. NepseAlpha 1 req/s, and it's **blocked from GitHub Actions** (403).
- **Merolagani:** use `aichart.merolagani.com` (a mirror; override with `NEPSE_ML_URL`). It drops "ghost rows" server-side, so its data is slightly incomplete.
- **nepsetrading** is sometimes truncated at the source. Never trust it without a second source (ShareHub/AKT8) or the daily totals.
- **Verify any floorsheet day** against `floorsheet_daily_totals` using `docs/daily_totals_check.sql`.
- Official OHLC **excludes odd lots (<10 shares)**. Close = last trade.
