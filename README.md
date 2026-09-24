# NEPSE Terminal

Personal "Bloomberg terminal" for NEPSE (Nepal Stock Exchange). Step 0:
project setup, downloader framework, and the first archive load.

## Setup

```sh
curl -LsSf https://astral.sh/uv/install.sh | sh   # once
export PATH="$HOME/.local/bin:$PATH"
export UV_PROJECT_ENVIRONMENT=$HOME/.venvs/nepse  # venv lives OUTSIDE the project
uv sync
```

The project sits on a Windows drive where small files are ~35x slower, so the
venv stays at `$HOME/.venvs/nepse` (Linux filesystem).

## Commands

```sh
uv run pytest
uv run nepse load-archives --source akt8 [--from YYYY-MM-DD --to YYYY-MM-DD] [--akt8-dir PATH] [--reload] [--workers 2]
uv run nepse load-archives --source hf [--hf-dir PATH] [--reload] [--workers 2]
uv run nepse load-archives --source viking --from 2014-05-05 --to 2023-12-31 [--viking-zip PATH] [--reload] [--workers 2]
uv run nepse fetch-counts --source merolagani --from 2014-05-05 --to 2024-08-01
uv run nepse fetch-floorsheet --source merolagani --days-from-gap 2.0 --exclude 2022-01-25:2023-12-31 --workers 8
uv run nepse status
```

Archive dirs default to `archives/hf` and `archives/akt8`, and the viking zip
to `archives/viking303/nepse-historical-floorsheet.zip`; env vars
`NEPSE_HF_DIR` / `NEPSE_AKT8_DIR` / `NEPSE_VIKING_ZIP` or the flags above
override them.
`--workers` is 1–4 (default 2): each worker handles one whole day, and only
the main process appends ingest_log rows. Workers use spawn (fork deadlocks
after polars' thread pool exists), with `POLARS_MAX_THREADS=2` each.
Viking days never overwrite a day already `done` from hf/akt8, and their
`rows_expected` (Merolagani's reported N) comes from `fetch-counts`, cached
in `data/raw/merolagani/floorsheet_counts.parquet` (1 request / 2 s).

Memory note: the WSL VM has 7.7 GB RAM. The loader streams one day at a
time (one clean file per day, nothing held across days) with
`POLARS_MAX_THREADS=2` per worker. If `free -m` available memory drops below
1.5 GB during a run, stop and report instead of continuing.

## Folder layout

```
src/nepse/          # pipeline package
  config.py         # paths + constants (archive dirs configurable) + resource caps
  schema.py         # polars schemas + validation per docs/SCHEMA.md
  storage.py        # raw (1/day) and clean (1/day) Parquet, atomic, within-day dedupe
  ingest_log.py     # pipeline manifest (SCHEMA.md section 10)
  http.py           # polite client for the scraper steps (unused in step 0)
  calendar.py       # trading days derived from data, no weekday assumption
  sources/archives.py  # HF CSV.gz + AKT8 Parquet -> canonical floorsheet
  cli.py            # load-archives / status
tests/              # pytest suite
data/
  clean/<table>/year=<Y>/<date>.parquet  # one file per day (floorsheet)
  clean/brokers/data.parquet             # small lookup table, single file
  raw/<source>/<table>/<date>.parquet  # (scraper steps)
  rejects/<table>/<date>.parquet       # rejected rows + reason
```
