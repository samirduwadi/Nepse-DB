# NEPSE Market Database

A self-updating historical database of the Nepal Stock Exchange (NEPSE): every trade since 2014, daily prices back to 1995, company fundamentals and market indices. The data is collected from several public sources, reconciled against NEPSE's own reported totals, and refreshed automatically after every trading day.

**Live demo:** [nepse-dashboard-two.vercel.app](https://nepse-dashboard-two.vercel.app), a Dune-style interface where you query a sample of the data in SQL (DuckDB in the browser) and turn results into dashboards.

## What's in it

| Table | Coverage |
|---|---|
| `floorsheet` (every trade) | 2014-05-05 → today, 100M+ trades |
| `ohlcv_daily` / `ohlcv_adjusted` | 824 symbols, 1995 → today, raw and corporate-action-adjusted |
| `indices_daily` | 17 indices (NEPSE from 1997, sub-indices from 2011) |
| `companies`, `sectors`, `symbol_history` | 900+ listed and delisted companies |
| `fundamentals_quarterly`, `dividends`, `corporate_actions` | quarterly fundamentals for 500+ symbols, dividends and share issues |
| `market_summary_daily`, `nepse_holidays` | NEPSE's own daily summary and trading calendar |

Full column definitions: [`docs/SCHEMA.md`](docs/SCHEMA.md) and [`docs/TABLES.md`](docs/TABLES.md).

## Architecture

```
 Public sources                Pipeline (Python, Polars)                 Storage / serving
 ──────────────                ─────────────────────────                 ─────────────────
 NEPSE (nepalstock)  ─┐        fetch ─► raw Parquet (as fetched)
 ShareHub            ─┤          │
 NepseTrading        ─┤          ▼
 Merolagani          ─┼──►     validate ─► rejects/ (row + reason)
 Chukul, ShareSansar ─┤          │
 Archives (HF, GitHub,─┘         ▼
  Kaggle)                      merge by source priority ─► clean Parquet ──► Backblaze B2   (full floorsheet,
                                 │                                            monthly Parquet)
                                 ▼                                       └─► MotherDuck     (prices, fundamentals,
                               reconcile vs reported totals                                  indices: queryable SQL)
                                 │
                         GitHub Actions: daily after market close, weekly fundamentals refresh
```

## Data quality

No single NEPSE data source is complete or always correct, so the pipeline treats every source as untrusted:

- **Multi-source merge with explicit priority.** Overlapping sources are combined per day on trade ID; the higher-priority source wins and every field-level mismatch is logged.
- **Reconciliation against reported totals.** A day is only marked `done` when its trade count and turnover match at least two independently reported daily totals.
- **Rejects, not silent drops.** Rows failing schema checks (e.g. `|amount − qty × rate|` out of tolerance) go to `data/rejects/` with a reason.
- **Calendar-aware completeness.** Expected trading days come from the official holiday list (including NEPSE's 2026 switch from a Sun–Thu to a Mon–Fri week), so missing days are detected, not assumed.
- **Price adjustment from our own corporate-action data**, validated against a third-party adjusted series (NABIL matches within 0.5% on 3,358 of 3,360 days).

## Automation

- `daily.yml` runs after market close (Sun–Fri, with a retry): restores state from B2, fetches every pending day, verifies it, rebuilds prices and adjustments, and publishes to B2 and MotherDuck. Failures alert by email and phone push.
- `weekly.yml` refreshes fundamentals, sectors, share issues and mergers.
- GitHub Actions is the only writer; a version check on the B2 state prevents conflicting writes.
- All credentials are GitHub Actions secrets; nothing secret is stored in the repository.

## Tech stack

Python 3.12 · Polars · DuckDB · PyArrow · httpx · Parquet · Backblaze B2 · MotherDuck · GitHub Actions · pytest · uv

## Running locally

```sh
curl -LsSf https://astral.sh/uv/install.sh | sh   # once
uv sync
uv run pytest
uv run nepse status
```

Main commands (`uv run nepse --help` for all):

```sh
uv run nepse daily [--day YYYY-MM-DD] [--dry-run]   # what the daily job runs
uv run nepse sync-down                              # restore state from B2 (needs B2_* env vars)
uv run nepse calendar-check --from 2025-01-01       # expected vs missing trading days
uv run nepse load-archives --source akt8|hf|viking  # historical backfill
```

Cloud commands need `MOTHERDUCK_TOKEN` and `B2_KEY_ID`, `B2_APP_KEY`, `B2_BUCKET`, `B2_ENDPOINT` in a local `.env` (gitignored).

More detail: [`ROADMAP.md`](ROADMAP.md) (build steps, source findings and decisions) and [`docs/OPERATIONS.md`](docs/OPERATIONS.md).

## Layout

```
src/nepse/            pipeline package (cli, storage, schema, daily/weekly jobs, sync)
src/nepse/sources/    one module per data source, plus merge/adjust logic
tests/                pytest suite (HTTP mocked; fixtures in docs/samples/)
docs/                 schema, table reference, operations, SQL views
.github/workflows/    daily, weekly and health-check jobs
```

Data itself is not in git: it lives in B2 and MotherDuck.

---
Personal project by [Samir Duwadi](https://www.linkedin.com/in/samirduwadi). Data belongs to its original sources; this project collects publicly available market data for analysis.
