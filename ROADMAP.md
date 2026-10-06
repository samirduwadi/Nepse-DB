# Roadmap

Status (2026-10-06): **Steps 0–7 done; daily and weekly updates run on GitHub Actions.** See "Handoff" below.

## Decided
- Private GitHub repo: github.com/samirduwadi/Nepse-DB (created 2026-09-24; code and docs only, the data stays out of git)
- Download all history, including the floorsheet
- Download everything locally into this directory first, then migrate it to the cloud
- Scheduling: GitHub Actions (2,000 min/month free on a private repo)
- Both dashboards (technical and fundamental), built one at a time

## Tech stack (approved 2026-09-23)
| Layer | Choice | Why |
|---|---|---|
| Scrapers | Python (async httpx, polars) | Scraping speed depends on the network, not the language. There are existing NEPSE libraries (e.g. NepseUnofficialApi). |
| Local store | Parquet files + DuckDB | Fast, compressed, and free |
| Cloud database | MotherDuck Lite (free: 10 GB, **30 min compute/day**) | Small tables only: companies, fundamentals, OHLCV, floorsheet summaries |
| Cloud file storage | Backblaze B2 (free: 10 GB, ~2,500 downloads + ~2,500 listings/day) | Full floorsheet as monthly Parquet, read by DuckDB on demand |
| Dashboard | Streamlit Community Cloud | Free, Python, one private app |

## Build steps
0. ✅ Setup: uv project, local git, per-day streaming loader, AKT8 + HF archives loaded (50.4M rows, 619 days, 813 MB)
1. ✅ Reachability from GitHub Actions (2026-09-24, run 36015477208): ShareHub, nepsetrading, nepsealerts, Chukul, Merolagani (main + aichart), GitHub, yonepse and nepalstock.com all work, with full-day totals verified (39,673). **Only NepseAlpha is blocked (HTTP 403, Cloudflare)**, so its weekly ratio refresh runs from the local PC.
2. ✅ Prices (OHLCV): raw downloads (ShareHub 627 symbols, GitHub 366, nepsetrading 1,302 series); `ohlcv_daily` 643,797 rows / 824 symbols, 1995→today (5C) + `open_fixed`/`ohlc_valid` (5D); `ohlcv_adjusted` + 1,938 adjustment factors (6C/6D; NABIL within 0.5% of nepsetrading on 3,358/3,360 days)
3. ✅ Company list and fundamentals: companies 905, dividends 2,488, corporate_actions 1,937, fundamentals_quarterly 4,281 (504 symbols)
4. ✅ Floorsheet: 2014-05-05 → 2026-09-22, 2,773 days, 101,930,404 trades (report: .tasks/STEP4_FINAL_REPORT.md)
5. Migrate the data to the cloud: ⏳ MotherDuck `nepse` has the small tables, the 6 OHLCV tables and the `rename_map` view (5E, 2026-10-05: partial floorsheet dropped, counts verified); floorsheet → B2 monthly Parquet (`python -m nepse.b2`, `scripts/run_b2.sh`); floorsheet summaries in MotherDuck (tables to be approved)
6. Daily updates on GitHub Actions (plan `.tasks/STEP6_GHA_PROPOSAL.md`, approved 2026-10-05: B2 = store of record, GitHub Actions the only writer; daily 15:45 NPT + retry 18:45, Sun–Fri): ✅ 6.0 nepalstock token/holidays/market-open/market-summary work from Actions (run 37309672096); ✅ 6.1 `nepse sync-up/sync-down` (state v1 on B2: clean 60 MB, raw 42 MB); ✅ 6.2 `nepse daily`; ✅ 6.3 daily.yml + all 6 secrets (keycheck.yml passed), schedule ON from 2026-10-05 (first scheduled run 10-06 15:45 NPT, to be verified); ✅ 6.4 `nepse weekly` + weekly.yml (Saturday 07:00 NPT; yonepse + Merolagani raw -> fundamentals_clean -> adjust -> publish) and the local NepseAlpha script (`scripts/run_nepsealpha_weekly.sh` -> `state/nepsealpha.tar.gz` on B2), committed locally, cron starts once pushed. Alerts: GitHub failure email; plus ntfy.sh phone push (secret NTFY_TOPIC).
7. Base-data gaps (survey `.tasks/STEP7A_REPORT.md`, approved 2026-10-05; built by opencode agents, verified, published 2026-10-06, B2 state v2):
   - ✅ 7B `sectors` (16) + `companies.sector_id`/`security_class`; weekly refresh
   - ✅ 7C `indices_daily` (17 indices, NEPSE 1997+, sub-indices 2011+; NEPSE turnover from verified daily totals, sub-index turnover from our floorsheet); daily top-up
   - ✅ 7D `market_summary_daily` (1 year history; market cap only from 2026-10-05 on); daily snapshot
   - ✅ 7E `share_issues` (815), `mergers` (198), `proposed_dividends` (179) from ShareSansar; weekly refresh. Rights book-close: only 9 recoverable (ShareHub announcements). 193 completed mergers are missing from `symbol_history` (next).
   - Later (nice): broker details, debentures, announcements, company profile snapshot. Skipped: financial statements (login), MF NAV, macro.
8. Technical dashboard
9. Fundamental dashboard

## Source findings (2026-09-23)

### Floorsheet
| Source | History from | Access | Notes |
|---|---|---|---|
| Chukul | 2022-01-25 | JSON API `/api/data/v2/floorsheet/bydate/?date=&page=&size=500` (500 rows per request max) | Complete for 2026-09-02 (39,673 rows). **Its firewall flagged our IP after heavy testing ("403 Attack Detected")**, so go slowly. |
| Merolagani | 2014-05-05 | ASP.NET postback form on `Floorsheet.aspx`, 500 rows per page | **Drops rows on its own server:** 39,626 of 39,673 for 2026-09-02, and filtered views drop rows too. It can't be made complete (see the verdict below). |
| HF urekmazino69 | 2024-01-02 to 2026-08-26 | CSV.gz, 730 MB, 603 days, 49.7M rows | **Trustworthy.** Row counts and turnover match Merolagani's totals to the paisa. Issues: `time` is empty before 2025-11-27; `contract_no` isn't unique, so compare rows by their values instead; on 2024-07-29 and 2024-08-01, rates are rounded to whole rupees, so re-download those two days. It's missing 3 sessions. |
| nepsealerts.com | about 2026-08-18 (recent only) | JSON API `/api/floorsheet?page=&page_size=&date=` (200 rows max per page; `count` plus `next` links) | Complete: 2026-09-02 = 39,673 rows. Its data comes from official NEPSE (`source: official_nepalstock`) and includes a trade time for every row. Too little history for the backfill; **a good backup source for daily updates** (about 250 requests per day). |
| nepsetrading.com | about 2024-08/09 (2024-08-01 = 0; 2024-09-02 = 160,579) | Public JSON, no login or cookies needed: `/api/chart-data?path=` + URL-encoded `/floorsheet/day?symbol=NEPSE&page=0&page_size=2000&date=YYYY-MM-DD` (**2,000 rows per page**; `total`, `totalQty`, `totalAmount`) | Complete: 2026-09-02 = 39,673; 2025-06-15 = 95,374; 2025-01-02 = 50,447 (all match AKT8), and the contract IDs carry the right date. **The best candidate for daily updates** (about 30–50 requests per day). Rate limit not yet tested. |
| aichart.merolagani.com | same as Merolagani | Same ASP.NET backend | A mirror that stayed up during the 2026-09-24 main-domain outage. The code now uses it by default (override with `NEPSE_ML_URL`). |
| GitHub AKT8/tradedata | 2025-01-01 to today (updated daily) | Parquet, about 609 MB, 395 days, 30.8M rows | **Cleanest source.** No duplicates, no nulls, and every amount matches quantity × rate. 2026-09-02 = 39,673 rows, identical to Chukul. Includes trade time and broker names. |

### Floorsheet backfill plan (approved)
| Date range | Source |
|---|---|
| 2025-01-01 → today | AKT8 archive |
| 2024-01-02 → 2024-12-31 | HF archive (re-download 2024-07-29 and 2024-08-01) |
| 2022-01-25 → 2023-12-31 | **Chukul combined with viking303** per day, joined on contract_id. Chukul's limit is 1 request/s per IP (HTTP 429 above that), so it runs at 0.95/s, about 19 hours, and can resume. Chukul isn't a strict superset: on 2022-01-25 it was missing all 57 NBF3 trades that viking had, so keep both. The day is `done` if the combined rows ≥ Merolagani's N. |
| 2014-05-05 → 2022-01-24 | **viking303 Kaggle dataset** (a Merolagani scrape, CC0, 2,678 daily CSVs, 1.28 GB zip, no login). Values are exact, but the **real gap was 7.7%** (3.98M of 51.65M rows): 105 files are truncated by more than 20%. Days with a gap ≥ 2% (440 outside the Chukul range) are **re-fetched directly from Merolagani** and combined with viking (step 4C). What remains is Merolagani's ghost-row gap (about 0.1–1% per day), which is accepted. |
- **Merolagani verdict:** it drops rows on its own server, and the same rows every time. Its count includes "ghost" rows that no page or filter ever shows. Paging, re-fetching, filtering per broker or per stock, and the company detail page all return the same 39,626 of 39,673 rows for 2026-09-02 (0.12% missing). It can't be made complete.
- **Calendar:** NEPSE moved from a Sun–Thu week to a Mon–Fri week around 2026-04-10. The shutdown gaps in 2025 (09-09 → 10-06 and 10-20 → 10-27) are real market closures, not missing data.

### Trading calendar (probe 2026-10-05, .tasks/STEP6F_REPORT.md)
- **Primary: nepalstock `GET /api/nots/holiday/list?year=YYYY`** (2010+, the whole current year published ahead; needs the site's wasm-cleaned token, e.g. via `nepse-sdk`). Rule "open = workday (Sun–Thu to 2026-04-09, Mon–Fri from 2026-04-10) and not on the list" matches all 403 trading days in 2025-01-01 → 2026-10-05 (0 mismatches, planner re-checked). Before 2025 the weekday rule needs per-period sets (e.g. Fridays traded May–Sep 2022).
- **Backup: ShareHub `/data/api/v1/holiday?year=`** (no auth, 2025+; wrongly lists the 2025-09-18 reopening) and `/holiday/today`.
- **Session final:** nepalstock `/api/nots/nepse-data/market-open` = `CLOSE` with today's `asOf` ≥ 15:00, plus our totals equal to `/api/nots/market-summary/`; fetch after 15:30 NPT. Not yet tested from GitHub Actions.

### Fundamentals
| Source | Has | History | Access |
|---|---|---|---|
| **Merolagani (primary)** | EPS, book value, P/E, P/B, dividends (cash and bonus), some bank ratios, quarterly reports | Dividends back to FY 067/68 | HTML `CompanyDetail.aspx?symbol=X` (tabs are loaded through form postbacks) |
| **NepseAlpha (secondary)** | EPS/P/E trailing 12 months, P/B, PEG, ROE, ROA, Graham number, quarterly growth | 8 quarters | HTML `search?q=X` (JSON embedded in the page's `data-page` attribute) |
| **yonepse (starting dataset)** | EPS, P/E, paid-up capital, profit, net worth per share, dividends, IPOs | about 4–5 years | Static JSON `shubhamnpk.github.io/yonepse/data/...` |
| ShareSansar | Dividends and book-closure dates | Latest | HTML |
| ShareHub | Prices (OHLC) since 2012 | — | JSON `data/api/v1/candle-chart/history?symbol=X&resolution=D` |
| NEPSE official | Company list plus PDF filings | — | API requires a token generated by the site's WebAssembly code |
- Bank ratios (NPL, CAR, CD ratio) are only partly available. We may need to parse them from quarterly reports later.

## Open questions
- (none open)

## Handoff (2026-10-06 ~03:30 NPT, moving from laptop to PC)
**State:** all data current to 2026-10-05; steps 0–7 done. Daily (15:45 + 18:45 NPT, Sun–Fri) and weekly (Sat 07:00 NPT) jobs run on GitHub Actions, with ntfy alerts; B2 state v2; MotherDuck has every small table. New machine setup: `SETUP.md`. Working rules: `docs/WORKING_NOTES.md`.

**Next, in order:**
1. Verify the first automatic daily run (2026-10-06, the first with step 7 code): 10-06 in B2 month 2026-10, 17 index rows for 10-06, market cap saved, B2 state v3, ntfy "OK".
2. Verify the first weekly run (Saturday 2026-10-10).
3. Owner decisions waiting: floorsheet summary tables (`.tasks/STEP5G_SUMMARIES_PROPOSAL.md`, on hold), `symbol_history` from the 193 completed mergers, the nice-to-have gaps (broker details, debentures, announcements, company profile), then dashboards (steps 8–9).
4. Small open items: label new bonus factors whose corporate action has no book-close date (cause shows `unknown`); 2024-09-01 has no second source; 123 equities lack listed_shares.

## Decisions log
- 2026-10-05: B2 is the store of record (state bundles + floorsheet months); GitHub Actions is the only writer, the PC runs `nepse sync-down` before working.
- 2026-09-24: Cloud split (Option A): MotherDuck Lite hit its 30 min/day compute limit after uploading ~40M floorsheet rows, so the full floorsheet lives on **Backblaze B2** (monthly Parquet, ETag = MD5 verified) and MotherDuck keeps only small tables and summaries. Azure rejected (blob storage free for 12 months only). R2 skipped (card).
- 2026-09-24: Adjusted prices (Option A): adjustment factors = nepsetrading adjusted ÷ our unadjusted close (2012+; covers bonus **and** rights), checked against our bonus-only factors from corporate_actions (98.8% of bonus steps match within 2%). Before 2012: bonus-only factors.
- 2026-09-24: Disputed 2024 days (2024-03-10, 2024-09-15): HF has value-duplicate rows (an HF data issue). Use ShareHub/nepsetrading.
- 2026-09-24: Order after prices: **fundamentals → daily updates → cloud migration**.
- 2026-09-24: OHLCV plan approved. Unadjusted: ShareHub price-history (primary, 2012+), GitHub Aabishkar2 CSVs (1995–2011 and backup), and OHLCV derived from the floorsheet (2014+; OHLC from lots of 10 or more shares, since official OHLC excludes odd lots; fills delisted symbols). Adjusted: nepsetrading's adjusted series stored now for cross-checking; our own adjusted prices are computed from corporate actions in the fundamentals step.
- 2026-09-23: the viking303 gap (about 0.1–1% of rows per day, 2014-05 → 2022-01) is accepted. Optional later: check whether ShareHub's API or Nepse Signal could fill it.
- 2026-09-23: `eps_ttm` (NepseAlpha, true TTM) is stored separately from `eps_annualized` (run-rate).
- 2026-09-24: dealer trades are kept: floorsheet/brokers broker ids are VARCHAR, dealer codes (e.g. `D01`) stored as text, 37,705 rejected rows recovered.
- 2026-09-24: floorsheet keeps the symbol as traded that day; renames live in symbol_history (seed: NIB→NIMB effective 2023-02-23), merges pick the date-valid symbol.
