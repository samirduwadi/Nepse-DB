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
| run_nepsealpha_weekly.sh | NepseAlpha refetch (1 req/s) + `nepsealpha-push` to B2 | weekly, PC only |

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

## Daily update
`uv run nepse daily [--day YYYY-MM-DD] [--no-publish] [--no-restore] [--dry-run]` (`src/nepse/daily.py`) is the one command the GitHub job runs. Exit 0 = OK or nothing to do, 1 = a day failed verification (or adjust `verify` found jumps), 2 = an error.
- **Order:** `sync-down` (the calendar needs `ingest_log` from the state bundle) -> refresh this year's holidays (nepalstock, else sharehub; both failing is fatal) -> pending days -> `sync-down --floorsheet-month` for their months -> re-fetch the sharehub/nepsetrading totals (old rows deleted) and store nepalstock's market-summary for today -> per day ShareHub floorsheet + `merge-raw`, nepsetrading as the fallback -> prices -> OHLCV -> adjust -> publish (`nepse.b2 --months`, `sync-up`, `nepse.cloud --tables ...`) -> report.
- **Pending days** = expected trading days after the last day with a `done` floorsheet row in `ingest_log` (also the 10 days before it, so a rolled-back day is retried). Today counts only if `calendar.session_final(today)` is true and the nepalstock market-summary is present (today is the NPT date). `--day` forces one day. `--dry-run` only reads: no restore, no holiday refresh, no writes.
- **Acceptance:** a day is accepted only if the clean day's rows and quantity equal, and its amount is within 0.01 of, at least 2 of the sharehub / nepsetrading / nepalstock reported totals. A day that fails is rolled back (clean file restored or removed, its `ingest_log` rows dropped), is not published, stays pending and makes the exit code 1.
- **Fallback:** if ShareHub's raw day is not `done`, or the merged day is not accepted, nepsetrading is fetched and merged (`merge-raw --sources nepsetrading`, priority sharehub = akt8 > nepsetrading > chukul). nepsetrading's `trade_time` differs slightly from ShareHub's; every other column is identical.
- **Partial floorsheet is safe:** on the runner only the pending months' day files exist. `ohlcv_floorsheet` is updated incrementally (`ohlcv.update_floorsheet_days` replaces only the pending days' rows), `build_symbols` / `fix_open_year` read `ohlcv_floorsheet` (never the day files), `build_adjusted_ref(..., partial=True)` keeps other symbols' rows, the symbols passed to the OHLCV build include the rename partners (`with_history_partners`, e.g. NIB/NIMB), and `adjust.trading_dates` unions the day files with `ohlcv_floorsheet`. `nepse build-ohlcv` is still the full local rebuild.
- **Prices** are refreshed only for the symbols traded on the accepted days (`--refresh-before <today>` on `sharehub_prices` / `nepsetrading_prices`; symbols fetched today are skipped).
- **Report:** one line per day (rows, amount, matching sources) plus totals, printed and appended to `$GITHUB_STEP_SUMMARY`. With `NTFY_TOPIC` set, a short message goes to `https://ntfy.sh/<topic>` ("NEPSE daily OK" / "NEPSE daily FAILED", high priority on failure; dates and counts only).
- Replay test (scratch root): `NEPSE_DATA_DIR=<scratch> uv run nepse sync-down`, then `--floorsheet-month YYYY-MM`, remove the day from the floorsheet, `ingest_log`, totals and OHLCV tables, then `NEPSE_DATA_DIR=<scratch> NEPSE_ML_COUNTS=<missing file> uv run nepse daily --no-restore --no-publish --day YYYY-MM-DD`. (`NEPSE_ML_COUNTS` otherwise points at the real `data/`.)

## Weekly update
`uv run nepse weekly [--no-restore] [--no-publish] [--ml-symbols SYM ...]` (`src/nepse/weekly.py`, `.github/workflows/weekly.yml`: Saturday 01:15 UTC = 07:00 NPT, same `nepse-writer` concurrency group and secrets as daily, 90 min timeout). Exit 0 = OK, 1 = adjust `verify` found jumps, 2 = an error.
- **Order:** `sync-down` + `state/nepsealpha.tar.gz` -> fresh yonepse snapshot -> `merolagani_company --refresh-before <today - 6 days> --workers 4 --rate 4` -> `fundamentals_clean --table all` -> adjust `factors`, `adjusted`, `verify` -> `sync-up` + `nepse.cloud --tables companies,dividends,corporate_actions,fundamentals_quarterly,adjustment_factors,ohlcv_adjusted` -> report (row counts before -> after, step summary, ntfy "NEPSE weekly OK/FAILED").
- **Merolagani raw is not in the state bundles** (~100 MB compressed), so the runner starts with none and fetches all ~830 symbols x 4 pages (~15-20 min at rate 4); `--refresh-before` only matters locally. Any failed symbol = exit 2 and no publish (a partial raw would publish degraded tables). `--ml-symbols` (testing) limits the fetch and implies `--no-publish`.
- `fundamentals_clean` uses the latest yonepse snapshot dir only, so older snapshots are not needed. The traded-symbol list (`_prices_common.floorsheet_symbols`) now reads `ohlcv_floorsheet` (same 825 symbols as the day files), and `adjust.trading_dates` no longer needs a `floorsheet/` dir, because the runner has no day files in the weekly job.
- Local test: `NEPSE_DATA_DIR=<scratch> uv run nepse weekly --no-publish --ml-symbols NABIL NICA EBL`. With the real `merolagani_company` raw copied into the scratch root first, the six published tables equal `data/clean/` (ignoring timestamps).

## NepseAlpha (local only)
NepseAlpha is blocked from GitHub (403). `scripts/run_nepsealpha_weekly.sh` (launch detached, logs to `logs/nepsealpha_weekly.log`) runs `nepsealpha --workers 1 --rate 1 --refresh-before <today>`, then `uv run nepse nepsealpha-push`: a deterministic tar.gz of `data/raw/nepsealpha/` uploaded single-part (ETag-verified, skipped when the MD5 is unchanged) to `state/nepsealpha.tar.gz`. It is a separate object, not part of `VERSION.json`, and sync-up/sync-down never touch it (the nepsealpha dir is excluded from the raw bundle, manifest included), so it cannot conflict with the GitHub writer. The weekly job downloads it; if the PC was off, the previous upload is reused.

## Source rules of thumb
- **Rate limits:** Chukul about 1 req/s per IP (429 above that). ShareHub is clean up to 20 req/s (we use 10–14). nepsetrading is clean to 12 (we use 8). Merolagani is server-bound at about 40 req/min regardless of workers; use ≤12 workers, since 16 heavy workers once coincided with an outage. NepseAlpha 1 req/s, and it's **blocked from GitHub Actions** (403).
- **Merolagani:** use `aichart.merolagani.com` (a mirror; override with `NEPSE_ML_URL`). It drops "ghost rows" server-side, so its data is slightly incomplete.
- **nepsetrading** is sometimes truncated at the source. Never trust it without a second source (ShareHub/AKT8) or the daily totals.
- **Verify any floorsheet day** against `floorsheet_daily_totals` using `docs/daily_totals_check.sql`.
- Official OHLC **excludes odd lots (<10 shares)**. Close = last trade.
