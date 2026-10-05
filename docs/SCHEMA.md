# NEPSE canonical schema (clean layer: `data/clean/<table>/year=YYYY/*.parquet`)
Raw stays source-shaped at `data/raw/<source>/<table>/<key>.parquet`; clean is one row per fact, below. Stack: Python (polars, httpx) → Parquet → DuckDB → MotherDuck.
## Global conventions
- snake_case; symbols `UPPER(TRIM())`, e.g. `NABIL`. Money in NPR. Percentages as percent units (`10.5`, not `0.105`).
- Dates in AD as DATE; times Nepal local (UTC+05:45); TIMESTAMP columns hold UTC. FY `fiscal_year` VARCHAR `'082-083'` (BS) + `fy_start_date` DATE computed via PyPI `nepali-datetime`: `nepali_datetime.date(BS_Y,4,1).to_datetime_date()` (1 Shrawan → AD).
- `source` VARCHAR enum: `chukul|merolagani|sharehub|nepse|nepsealpha|sharesansar|yonepse|hf_urekmazino69|akt8_tradedata|hf_ankitsanjyal`.
- Every clean table has `ingested_at TIMESTAMP` (UTC). Partition clean by `year` (AD year of main date; see per table).
- Trading-day calendars must not assume a fixed weekday set: NEPSE week changed Sun–Thu → Mon–Fri around 2026-04-10 (seen in both archives).
## 1. companies — master; grain: one row per symbol ever listed (incl. delisted/merged)
| name | type | null | description | example |
|---|---|---|---|---|
| symbol | VARCHAR | no | PK, NEPSE ticker | `NABIL` |
| name | VARCHAR | no | full name | `Nabil Bank Limited` |
| sector | VARCHAR | yes | NEPSE sector (raw text, kept one release) | `Commercial Banks` |
| instrument_type | VARCHAR | no | equity/mutual_fund/debenture/promoter/preferred | `equity` |
| sector_id | INTEGER | yes | issuer sector, FK -> sectors.sector_id (null = unknown) | `37` |
| security_class | VARCHAR | no | equity/promoter_share/mutual_fund/debenture/preference_share | `equity` |
| listed_shares | BIGINT | yes | units listed | `270569970` |
| paid_up_capital | DECIMAL(18,2) | yes | NPR | `27056997000.00` |
| face_value | DOUBLE | yes | NPR per share | `100.0` |
| listing_date | DATE | yes | AD | `1994-05-12` |
| status | VARCHAR | no | active/suspended/delisted/merged | `active` |
| nepse_security_id | INTEGER | yes | NEPSE id (NABIL=131) | `131` |
| updated_at | TIMESTAMP | no | source refresh, UTC | `2026-09-17T17:45:50Z` |
| source | VARCHAR | no | winner source | `merolagani` |
| ingested_at | TIMESTAMP | no | UTC | `2026-09-23T06:00:00Z` |
- PK `symbol`. No partition (small). Validation: symbol unique/uppercase; listed_shares>0; paid_up≈listed×face (±1%).
- Map: merolagani `Listed Shares/Total Paidup Value/Sector/Company Name`→cols; nepsealpha `masterData.shares_outstnading/book_value + stocksGenralInfo.* + stock_info.sector`→cols; yonepse `profiles.json rows[id→nepse_security_id,symbol,status]`→cols; nepalstock `nots/company/list + nots/security/profile/{id}`→cols; sharesansar company info→cols.
- `sector_id`/`security_class` (STEP7B): class from the messy `sector` text first (`Mutual Fund`, `Corporate Debenture`/`CORPDEBEN`, `Promotor Share`/`PROMOTSHARE`, `Preferred Stock`), else `instrument_type` (`mutual funds`, `non-convertible debentures`, `preference shares`), default `equity`. Issuer `sector_id` from nepalstock `/api/nots/company/list` (all 160 non-equity listings carry it) and `/api/nots/security/{id}` for the promoter rows; falls back to mapping `sector` text; null for the 4 symbols not in nepalstock (CLBSL, CLBSLP, HEIPO, SABSLP).
## 2. symbol_history — renames/mergers; grain: one event
| name | type | null | description | example |
|---|---|---|---|---|
| old_symbol | VARCHAR | no | PK part (illustrative) | `OLDCO` |
| new_symbol | VARCHAR | no | PK part (illustrative) | `NEWCO` |
| effective_date | DATE | no | PK part, AD | `2020-01-01` |
| event_type | VARCHAR | no | rename/merger/acquisition/split | `rename` |
| ratio | VARCHAR | yes | swap, e.g. | `1:0.5` |
| source | VARCHAR | no | | `nepse` |
| ingested_at | TIMESTAMP | no | UTC | `2026-09-23T06:00:00Z` |
- PK `(old_symbol,new_symbol,effective_date)`. Validation: dates real trading-era; join check every floorsheet/ohlcv symbol resolves via history.
- Seed (2026-09-24, from floorsheet source agreement): NIB→NIMB rename effective 2023-02-23 (first trade date all sources agree on NIMB). Stored at `data/clean/symbol_history/data.parquet`; more mergers later in the fundamentals phase.
- Map: nepalstock `nots/security/corporate-actions` + notices→rows; sharesansar/merolagani AGM/news (manual/curated)→rows.
## 3. floorsheet — grain: one trade; partition `year(trade_date)`
| name | type | null | description | example |
|---|---|---|---|---|
| contract_id | VARCHAR | no | PK, composite code not number | `2026090205010473` |
| trade_date | DATE | no | AD | `2026-09-02` |
| trade_time | TIME | yes | null when source lacks it | `10:46:00` |
| symbol | VARCHAR | no | | `NABIL` |
| buyer_broker | VARCHAR | no | broker id or dealer code (`58`, `D01`) | `58` |
| seller_broker | VARCHAR | no | broker id or dealer code | `26` |
| quantity | BIGINT | no | whole units only; fractions rejected | `10` |
| rate | DECIMAL(12,2) | no | NPR, exact (summed/compared) | `540.60` |
| amount | DECIMAL(18,2) | no | NPR | `5406.00` |
| source | VARCHAR | no | | `akt8_tradedata` |
| ingested_at | TIMESTAMP | no | UTC | `2026-09-23T06:00:00Z` |
- PK `contract_id`. Type calls (verified): VARCHAR because IDs grew 15 digits (2018 `201801025670587`)→16 (2026 `2026090205010473`); both fit BIGINT today but it is a date+seq code, string joins HF/ML/AKT8 exactly and is overflow-proof. Quantity BIGINT: NEPSE trades whole units only (fullcrawl 2026-09-02: 39,626 rows all whole after comma-strip `2,880`→2880).
- Validation: qty>0 whole (fractional qty, e.g. Chukul `40.0` with nonzero fraction, is a data error: log and reject, never round); rate>0, amount>0; `|amount−qty×rate| ≤ MAX(1.00, 0.001×amount)` — accepted starting rule, review after first full backfill; brokers match `^\d{1,3}$` or `^[A-Z]\d{1,3}$` (numeric ids stored without leading zeros, dealer codes like `D01` kept as text; anything else → `bad broker`); no dup contract_id; trade_date matches file/partition.
 - Symbol is as traded on that date (see symbol_history for renames, e.g. NIB→NIMB 2023-02-23).
- Map: merolagani `txn/qty/rate/amount/buyer/seller` (strip commas; numbers only, no time)→row; HF `contract_no/calculation_date/time/stock_symbol/buyer/seller/quantity/rate/amount` (+`id` kept in raw only)→row; AKT8 `contractId→VARCHAR/businessDate→trade_date/tradeTime→trade_time/symbol/buyerMemberId/sellerMemberId (numbers only; names go to brokers)/contractQuantity/contractRate/contractAmount`→row; Chukul `contract id/qty/rate/amount`→row (reject fractional qty).
## 4. ohlcv_daily — grain: symbol×day, raw unadjusted; partition `year(trade_date)`
| name | type | null | description | example |
|---|---|---|---|---|
| symbol | VARCHAR | no | PK part | `NABIL` |
| trade_date | DATE | no | PK part | `2026-08-26` |
| open | DOUBLE | yes | NPR raw | `873.0` |
| high | DOUBLE | yes | NPR raw | `879.0` |
| low | DOUBLE | yes | NPR raw | `851.0` |
| close | DOUBLE | yes | NPR raw | `879.0` |
| prev_close | DOUBLE | yes | null if unknown | `873.0` |
| volume | BIGINT | yes | units | `799` |
| turnover | DOUBLE | yes | NPR | `5406.0` |
| trades | INTEGER | yes | count | `42` |
| source | VARCHAR | no | | `sharehub` |
| ingested_at | TIMESTAMP | no | UTC | `2026-09-23T06:00:00Z` |
| open_fixed | DOUBLE | yes | drawable open (rule below) | `609.0` |
| open_fixed_source | VARCHAR | yes | raw/floorsheet/clamped | `floorsheet` |
| ohlc_valid | BOOLEAN | yes | range check on raw OHLC | `false` |
- PK `(symbol,trade_date)`. Adjusted prices NOT stored; derived later via corporate_actions. Validation: high≥low, high≥open/close≥low; volume/turnover≥0.
- `open` is never touched: it stays exactly as the winning source gave it. `open_fixed` is the drawable open: raw `open` if inside `[low, high]`, else the floorsheet-derived open if inside, else `open` clamped into `[low, high]` (unchanged when low/high/open is null). `ohlc_valid` is false when any of open/high/low/close is null or outside the range.
- Map: sharehub `time(ms)→trade_date/open/close/high/low/volume` (no turnover/trades)→row; NEPSE daily price + merolagani price history→full rows. HF urekmazino69 has NO daily stock prices (floorsheet + indices only). Cross-check: derive OHLCV from floorsheet per symbol×day (open=first trade by time/contract_id, high/low=max/min rate, close=last, volume=sum qty, turnover=sum amount, trades=count) and diff vs scraped row.
## 5. indices_daily — grain: index×day; partition `year(trade_date)`
| name | type | null | description | example |
|---|---|---|---|---|
| index_name | VARCHAR | no | PK part: NEPSE/Sensitive/Float/Sensitive Float + 13 sub-indices | `NEPSE` |
| trade_date | DATE | no | PK part | `2026-08-26` |
| open | DOUBLE | yes | | `2558.0` |
| high | DOUBLE | yes | | `2570.0` |
| low | DOUBLE | yes | | `2550.0` |
| close | DOUBLE | yes | | `2558.35` |
| prev_close | DOUBLE | yes | previous session's close (nepsetrading only) | `2566.77` |
| turnover | DOUBLE | yes | NPR | `4773900000.0` |
| volume | BIGINT | yes | shares | `9000000` |
| transactions | INTEGER | yes | | `85000` |
| index_id | INTEGER | no | nepalstock index id (58 NEPSE, 51 BANKING, …) | `58` |
| is_sub_index | BOOLEAN | no | false for NEPSE/Sensitive/Float/Sensitive Float | `false` |
| source | VARCHAR | no | per-field provenance, `field=source` joined by commas | `ohlc=nepsetrading,turnover=floorsheet_totals,prev_close=nepsetrading` |
| ingested_at | TIMESTAMP | no | UTC | `2026-10-05T17:50:00Z` |
- PK `(index_name,trade_date)`, file `data/clean/indices_daily/year=YYYY/data.parquet`. `index_name` is the fixed 17-value list in `nepse.sources.indices.INDICES` (sharehub symbols = nepsetrading codes = `sectors.sub_index_name`). Validation: index_name from that list; close>0; high≥max(open,close); low≤min(open,close); bad rows go to `data/rejects/indices_daily/<year>.parquet` with a `reason` (76 rows: 68 TRADING + 8 MANUFACTURE sessions with 0 OHLC at the source). Monotony is not required (corrections allowed, newest wins).
- `source` is per field, not one enum value (STEP7C): OHLC + `prev_close` from nepsetrading; turnover/volume/transactions from our own data (see the next line), falling back to sharehub's index series where we have none. Before 2016-10-06 (sharehub's first day) only OHLC exists, so `turnover/volume/transactions` are null and the source is `ohlc=nepsetrading,prev_close=nepsetrading`.
- **Turnover/volume/transactions (STEP7C fix).** sharehub's index series serves intraday snapshots (its `turnover`/`volume`/`transactions` disagree with its own floorsheet totals on 115 of the 403 days in 2025+, always lower), so those three columns come from our own data instead: **NEPSE** from `floorsheet_daily_totals` (`turnover=floorsheet_totals`) — the most authoritative reported total wins (nepalstock > sharehub > nepsetrading) and only when at least 2 sources agree (trades and quantity exact, amount within 0.01), our clean floorsheet day counting as a witness; **the 13 sub-indices** from our own floorsheet (`turnover=own_floorsheet`), equity securities of the sector only (promoter shares, debentures and preference shares are not in a sub-index) and only on days our floorsheet is verified (its market sum agrees with a reported total) — before 2022 our floorsheet still has the chukul/viking gaps, so those days keep sharehub's value. `SENSITIVE`/`FLOAT`/`SENFLOAT` have no such source and stay on sharehub's index series.
- Map: nepsetrading `/api/chart-data?path=/historical-chart/daily/unadjusted?code=<CODE>` (`t/o/h/l/c/pc`→trade_date/OHLC/prev_close; its `v` is **not** the official turnover — for NEPSE it is the float index turnover — so it stays in raw only) + sharehub `/data/api/v1/index/date-wise-data?indexId=&page=&size=` (`date/open/high/low/close/volume/transactions/turnover`) →row. Daily top-up: sharehub `/data/api/v1/index/date-wise-analysis?date=` (all 17 indices in one call, OHLC+turnover for the day just closed), nepsetrading as the fallback (`nepse.sources.indices.topup`, called by `nepse daily`, which applies the same turnover correction).
- Data quality (2026-10-05): after the correction NEPSE turnover matches `floorsheet_daily_totals` on 403/403 days in 2025+ (volume and transactions too) and nepalstock's official `market-summary-history` on 229/232 (the 3 others differ by 0.0001-0.0015%). The 8,844 corrected sub-index rows are identical to sharehub's on 99.3%; the 65 that differ are the snapshot days. NEPSE closes match nepalstock's live `nots/nepse-index` exactly (its `close` field is the previous session's close; `currentValue` is the session's own).
## 6. fundamentals_quarterly — grain: symbol×fiscal_year×quarter; partition `year(fy_start_date)`
| name | type | null | description | example |
|---|---|---|---|---|
| symbol | VARCHAR | no | PK part | `NABIL` |
| fiscal_year | VARCHAR | no | PK part, BS | `082-083` |
| quarter | SMALLINT | no | PK part 1–4 | `4` |
| fy_start_date | DATE | no | AD, via nepali-datetime | `2025-07-17` |
| eps | DOUBLE | yes | reported for qtr | `24.66` |
| eps_annualized | DOUBLE | yes | run-rate: cumulative profit ÷ shares × 4/Q (yonepse, merolagani) | `28.36` |
| eps_ttm | DOUBLE | yes | true trailing 12 months (nepsealpha `eps_ttm`) | `27.74` |
| bvps | DOUBLE | yes | book value/share | `247.28` |
| net_profit | DECIMAL(18,2) | yes | NPR | `7127566000.00` |
| revenue | DECIMAL(18,2) | yes | operating income | `6764646000.00` |
| reserves | DECIMAL(18,2) | yes | NPR | `null` |
| paid_up_capital | DECIMAL(18,2) | yes | NPR | `27056996729.00` |
| roe | DOUBLE | yes | percent units | `11.36` |
| roa | DOUBLE | yes | percent units | `1.08` |
| pe | DOUBLE | yes | × | `20.39` |
| pb | DOUBLE | yes | × | `2.29` |
| npl | DOUBLE | yes | bank-only % | `null` |
| car | DOUBLE | yes | bank-only % | `null` |
| cd_ratio | DOUBLE | yes | bank-only % | `null` |
| net_interest_income | DECIMAL(18,2) | yes | bank-only NPR | `null` |
| deposits | DECIMAL(18,2) | yes | bank-only NPR | `null` |
| loans | DECIMAL(18,2) | yes | bank-only NPR | `null` |
| base_rate | DOUBLE | yes | bank-only % | `null` |
| spread | DOUBLE | yes | bank-only % | `null` |
| report_published_date | DATE | yes | submitted_date AD | `2025-08-12` |
| source | VARCHAR | no | winner | `yonepse` |
| ingested_at | TIMESTAMP | no | UTC | `2026-09-23T06:00:00Z` |
- PK `(symbol,fiscal_year,quarter)`. Percents stored ×100 (nepsealpha `roe 0.1136`→`11.36` on ingest; verified NABIL props 2026-09-23). Conflict rule: raw keeps all sources; clean picks per field group (tie-break newest report_published_date):
| field group | priority |
|---|---|
| dividends + history before last 8 qtrs | merolagani > yonepse > sharesansar |
| ratios (pe, pb, roe, roa, eps_ttm) | nepsealpha > merolagani > yonepse |
| eps_annualized | yonepse > merolagani |
| quarterly eps/net_profit/bvps/paid_up | yonepse > nepsealpha > merolagani |
- Bank fields (npl, car, cd_ratio, deposits, loans, net_interest_income, base_rate, spread) stay NULL for now; parsing them from quarterly-report PDFs is a later phase.
- Validation: quarter 1–4; eps_annualized≈eps×4/Q for Q1–Q3 (±5% warn, banks seasonal); bvps>0; pe sign matches eps sign.
- Map: yonepse `reports[{quarter→1–4, fy_nepali 2082-2083→082-083, eps, pe, paid_up_capital, profit→net_profit, net_worth_per_share→bvps, documents[0].submitted_date→report_published_date}]` (NABIL Q4 081-082 verified); nepsealpha `financialsEPS.value→eps + quartesGrowths[eps_ttm→eps_ttm/roe_ttm×100/roa_ttm×100/net_profit/revenue/bvps] + otherQuartGrowths[pe/pb]`→rows; merolagani snapshot EPS/PB→latest quarter only; sharesansar→none (PDF links to raw).
## 7. dividends — grain: symbol×fiscal_year×payout; no partition
| name | type | null | description | example |
|---|---|---|---|---|
| symbol | VARCHAR | no | PK part | `NABIL` |
| fiscal_year | VARCHAR | no | PK part `082-083` | `082-083` |
| seq | SMALLINT | no | PK part, payout # in FY, default 1 | `1` |
| cash_pct | DOUBLE | yes | % | `10.80` |
| bonus_pct | DOUBLE | yes | % | `5.00` |
| total_pct | DOUBLE | yes | % | `15.80` |
| announcement_date | DATE | yes | AD | `2026-09-17` |
| agm_date | DATE | yes | AD | `2026-01-12` |
| book_close_date | DATE | yes | AD | `2026-09-30` |
| status | VARCHAR | no | proposed/approved/distributed | `proposed` |
| source | VARCHAR | no | | `yonepse` |
| ingested_at | TIMESTAMP | no | UTC | `2026-09-23T06:00:00Z` |
- PK `(symbol,fiscal_year,seq)`. Normalize `2082/2083`→`082-083`. `seq` exists because one FY can have two payouts (merolagani shows two rows for FY 079-080). Validation: total≈cash+bonus (±0.01); pct 0–100.
- Map: yonepse `records[bonus/cash/total/announce→announcement_date/bookclose→book_close_date/fiscalYear]`→row; merolagani inline history (to FY 067-068) + announcements `Cash Dividend/Bonus/Bookclose/AGM date`→row; sharesansar latest div row→row; nepsealpha payout ratios→not stored (different grain).
## 8. corporate_actions — grain: one issue event; no partition (tiny)
| name | type | null | description | example |
|---|---|---|---|---|
| symbol | VARCHAR | no | PK part | `NABIL` |
| action_type | VARCHAR | no | PK part: right/ipo/fpo/auction/debenture | `right` |
| open_date | DATE | no | PK part | `2024-03-01` |
| ratio | VARCHAR | yes | e.g. | `1:0.5` |
| price | DOUBLE | yes | NPR (premium incl.) | `100.0` |
| units | BIGINT | yes | | `5000000` |
| close_date | DATE | yes | | `2024-03-15` |
| book_close_date | DATE | yes | | `2024-02-20` |
| source | VARCHAR | no | | `sharesansar` |
| ingested_at | TIMESTAMP | no | UTC | `2026-09-23T06:00:00Z` |
- PK `(symbol,action_type,open_date)`. Validation: open≤close; ratio matches `^\d+(\.\d+)?:\d+(\.\d+)?$` when present.
- Map: yonepse `ipo/{upcoming,old}.json`→ipo rows; sharesansar right/auction tabs→rows; merolagani Right headers→rows; nepalstock `nots/application/*` PDFs→raw, parsed rows.
## 9. brokers — grain: one broker; no partition (tiny)
| name | type | null | description | example |
|---|---|---|---|---|
| broker_id | VARCHAR | no | PK: numeric id or dealer code | `58` |
| name | VARCHAR | no | canonical | `Sri Hari Securities Pvt. Ltd.` |
| active | BOOLEAN | no | seen in last year | `true` |
| ingested_at | TIMESTAMP | no | UTC | `2026-09-23T06:00:00Z` |
- PK `broker_id`. `brokers` is the lookup table: floorsheet stores ids/codes only, names live here. Authority for names is AKT8 `buyerBrokerName/sellerBrokerName` (full names). Validation: id matches `^\d{1,3}$` or `^[A-Z]\d{1,3}$`; one canonical name per id (dealer codes have no lookup name yet).
- Map: AKT8 `buyerMemberId/sellerMemberId + buyerBrokerName/sellerBrokerName`→rows; numeric ids stored without leading zeros, dealer codes kept as text (no names stored in floorsheet).
## 10. ingest_log — pipeline manifest; grain: one fetch attempt; partition `year(fetched_at)`
| name | type | null | description | example |
|---|---|---|---|---|
| source | VARCHAR | no | PK part | `merolagani` |
| table_name | VARCHAR | no | PK part | `floorsheet` |
| partition_key | VARCHAR | no | PK part: date/symbol | `2026-09-02` |
| status | VARCHAR | no | pending/done/failed/partial | `done` |
| rows_fetched | INTEGER | yes | actual | `39626` |
| rows_expected | INTEGER | yes | site total, null if none | `39626` |
| fetched_at | TIMESTAMP | no | PK part, UTC | `2026-09-23T06:00:00Z` |
| error | VARCHAR | yes | | `null` |
- PK `(source,table_name,partition_key,fetched_at)`. Done rule: `done` only when site reports a total and rows_fetched==rows_expected (e.g. merolagani "Showing 1-500 of N"); sources with no total (sharehub candles) use `done`+rows_fetched with null expected; mismatch→`partial`.
## 11. floorsheet_daily_totals — each source's reported daily totals; grain: one row per (source, day)
| name | type | null | description | example |
|---|---|---|---|---|
| source | VARCHAR | no | PK part: `merolagani`, `sharehub` or `nepsetrading` | `sharehub` |
| trade_date | DATE | no | PK part | `2024-10-15` |
| trades | INTEGER | no | reported number of transactions (0 on no-trade days) | `35648` |
| quantity | BIGINT | no | reported total quantity | `6417267` |
| amount | DECIMAL(18,2) | no | reported total amount | `3062337799.24` |
| fetched_at | TIMESTAMP | no | UTC | `2026-09-24T06:00:00Z` |
- PK `(source,trade_date)`. Stored at `data/clean/floorsheet_daily_totals/<source>.parquet` (one file per source, rewritten atomically after each batch).
- Map: merolagani `Total Quantity/Total Amount/of N records`→row; sharehub page 1 `totalTrades/totalQty/totalAmount`→row; nepsetrading page 0 `total/totalQty/totalAmount`→row.
## 12. nepse_holidays — official market holidays; grain: one row per (source, holiday date)
| name | type | null | description | example |
|---|---|---|---|---|
| holiday_date | DATE | no | PK part | `2026-09-21` |
| description | VARCHAR | no | source's text | `Emergency Market Close` |
| source | VARCHAR | no | PK part: `nepalstock` or `sharehub` | `nepalstock` |
| year | INTEGER | no | year of the fetch (= year of holiday_date) | `2026` |
| fetched_at | TIMESTAMP | no | UTC | `2026-10-05T12:00:00Z` |
- PK `(source,holiday_date)`. Stored at `data/clean/nepse_holidays/data.parquet`; both sources' rows are kept (no merging); each fetch atomically replaces that source+year. Weekends are not listed.
- Map: nepalstock `holiday/list?year=` `holidayDate/holidayDescription`→row (2010+); sharehub `holiday?year=&page=` `date/description`→row (2025+, `isActive=false` skipped). sharehub lists 2025-09-18 "Emergency Holiday" although NEPSE traded that day; `calendar.holidays()` therefore prefers nepalstock per year.
## 13. sectors — official sectors + trading classes; grain: one row per sector
| name | type | null | description | example |
|---|---|---|---|---|
| sector_id | INTEGER | no | PK: nepalstock id 37–52; 900+ for extra classes | `37` |
| name | VARCHAR | no | official name | `Non Life Insurance` |
| regulator | VARCHAR | yes | e.g. `Nepal Rastra Bank` | `Nepal Rastra Bank` |
| is_issuer_sector | BOOLEAN | no | false for mutual fund/debenture/promoter/preference | `true` |
| sub_index_name | VARCHAR | yes | e.g. `BANKING` (matches indices_daily); null if none | `BANKING` |
| nepse_index_id | INTEGER | yes | nepalstock index id | `51` |
| sharehub_index_id | INTEGER | yes | sharehub index id | `5` |
| ingested_at | TIMESTAMP | no | UTC | `2026-10-05T18:00:00Z` |
- PK `sector_id`. 12 issuer sectors (nepalstock `/api/nots/sector`) + 4 extra classes: 900 Mutual Fund (sub-index MUTUAL, nepse_index_id 66, sharehub 16), 901 Corporate Debenture, 902 Promoter Share, 903 Preference Share (no sub-index for the last three).
- Map: nepalstock `nots/sector`→rows; `nots/company/list`+`nots/security/{id}`+`nots/security?nonDelisted=false`→`companies.sector_id`; sharehub `/data/api/v1/index`→`sharehub_index_id`.
## 14. market_summary_daily — NEPSE's own daily summary; grain: one row per trade date
| name | type | null | description | example |
|---|---|---|---|---|
| trade_date | DATE | no | PK | `2026-10-05` |
| turnover | DECIMAL(18,2) | no | Total Turnover, NPR | `3279509836.32` |
| traded_shares | BIGINT | no | Total Traded Shares | `9003388` |
| transactions | INTEGER | no | Total Transactions | `44777` |
| scrips_traded | INTEGER | no | Total Scrips Traded | `359` |
| market_cap | DECIMAL(20,2) | yes | Total Market Capitalization; null for backfilled days (not served) | `4415138034376.50` |
| float_market_cap | DECIMAL(20,2) | yes | Total Float Market Capitalization; null for backfilled days | `1496084453662.90` |
| source | VARCHAR | no | `nepalstock` | `nepalstock` |
| fetched_at | TIMESTAMP | no | UTC | `2026-10-05T16:55:40Z` |
- PK `trade_date`. Stored at `data/clean/market_summary_daily/data.parquet`, rewritten atomically; the daily job upserts the same date, keeping whichever row has a market cap.
- Backfill (nepalstock `GET /api/nots/market-summary-history`) is 232 rows = 2025-10-07..2026-10-05 and ignores `page/size/limit`, so one year is the full depth; market cap for those days cannot be recovered and stays null (sharehub `date-wise-market-summary`/`date-wise-market-cap` return 404). Market cap is collected only from `GET /api/nots/market-summary/` snapshotted after each accepted session, so it accumulates from now on.
- Cross-check: `turnover/traded_shares/transactions` must equal `floorsheet_daily_totals` (nepalstock, else sharehub, else nepsetrading) on the same day, turnover within 0.01. 229/232 days match (2026-03-26, 2026-07-29, 2026-09-16 differ by exactly one trade; sharehub and nepsetrading agree with each other there).
## 15. share_issues — one row per share issue (IPO/FPO/rights/mutual fund/auction); grain: one issue
| name | type | null | description | example |
|---|---|---|---|---|
| symbol | VARCHAR | no | PK part: NEPSE ticker | `HPPL` |
| company_name | VARCHAR | yes | legal name | `Himalayan Power Partner Limited` |
| issue_type | VARCHAR | no | PK part: `ipo`, `fpo`, `right`, `mutual_fund`, `auction`, `other` | `right` |
| share_type | VARCHAR | yes | sharesansar's `displayable_share_type` | `Others` |
| company_id | BIGINT | yes | sharesansar company id | `464` |
| units | DOUBLE | yes | total units issued | `1000000.0` |
| price | DOUBLE | yes | issue price, NPR | `100.0` |
| price_low | DOUBLE | yes | auction price range low | `495.0` |
| price_high | DOUBLE | yes | auction price range high | `500.0` |
| ratio | VARCHAR | yes | rights only, as written (`1:1`, `1: 0.56621279`) | `1:1` |
| open_date | DATE | yes | subscription opens | `2026-04-30` |
| close_date | DATE | yes | subscription closes | `2026-05-04` |
| extended_close_date | DATE | yes | later closing date when sharesansar lists the issue twice | `2011-11-19` |
| book_close_date | DATE | yes | rights record date, only when a source states it 0-60 days before `open_date` | `2026-03-24` |
| book_close_raw | VARCHAR | yes | the date as written (`3/24/2026`, `4/27/2082 BS`) | `4/27/2082 BS` |
| final_date | DATE | yes | allotment/final date | `2026-05-11` |
| listing_date | DATE | yes | NEPSE listing date | `2026-05-20` |
| announcement_date | DATE | yes | from the announcement url slug (`...-2026-08-25`) | `2026-08-25` |
| issue_manager | VARCHAR | yes | underwriter/issue manager | `NMB Capital Limited` |
| status | VARCHAR | no | `announced`, `upcoming`, `open`, `closed`, `allocated`, `listed` | `listed` |
| status_code | INTEGER | yes | sharesansar's raw status (-2 announced, 1 otherwise) | `1` |
| right_eligibility_url | VARCHAR | yes | eligibility notice link | `https://www.nicasiacapital.com/bonus-share` |
| announcement_url | VARCHAR | yes | offer letter / result announcement | `https://www.sharesansar.com/announcementdetail/...` |
| source | VARCHAR | no | `sharesansar` | `sharesansar` |
| ingested_at | TIMESTAMP | no | UTC | `2026-10-06T15:30:00Z` |
- PK `(symbol, issue_type, open_date)`. Stored at `data/clean/share_issues/data.parquet`, rewritten atomically; the raw caches are `data/raw/sharesansar/existing-issues_type<N>.json`.
- Map: sharesansar `GET /existing-issues?type=1..6&draw=1&start=N&length=50` (DataTables JSON, `X-Requested-With: XMLHttpRequest`, 1 req/s). Type meanings confirmed from the rows: 1 IPO to the public (268), 2 FPO (23), 3 rights (323, the only type with a `ratio_value`), 4 mutual fund (77, price 10), 5 auction for affected locals (124), 6 one 2015 row of another kind (`other`). **The endpoint answers HTTP 202 with an empty shell for `length>=60`, so pages are 50 rows.**
- `status`: sharesansar only sends -2 and 1, so the rest is read off the dates (listed when `listing_date`, allocated when `final_date` has passed, else upcoming/open/closed).
- `book_close_date` is not served by sharesansar, and its `/events/<date>` pages only carry dividend/AGM closures (no rights closure exists for the two latest rights). It comes from sharehub `GET /data/api/v1/announcement?symbol=X&pageIndex=N` (10 items per page whatever `pageSize` says, items repeat across pages, cache in `data/raw/sharehub/announcement_<symbol>.json`), whose bodies read `Book Close Date : M/D/YYYY` in **both** Gregorian and Bikram Sambat; BS years are converted with `nepali_datetime`. A candidate is only accepted when it lies 0-60 days before `open_date` and the announcement mentions rights (9 of 322 rights matched; the rest stay null).
- Cross-check vs `corporate_actions` rights: 173 (symbol, ratio) pairs overlap after normalising the ratio text, 134 exist only here, and all 289 of our rights rows still have no book close date.
## 16. mergers — one row per merger/acquisition; grain: one merger
| name | type | null | description | example |
|---|---|---|---|---|
| merger_id | BIGINT | yes | sharesansar company id of the surviving company (null while in process) | `47` |
| new_symbol | VARCHAR | yes | PK part: the surviving/merged company's ticker | `PFL` |
| new_name | VARCHAR | yes | PK part: its name | `Pokhara Finance Limited` |
| merged_names | VARCHAR | yes | PK part: the participants, ` \| ` separated | `Pokhara Finance Limited \| Samriddhi Finance Company Limited` |
| participant_count | INTEGER | yes | how many names in `merged_names` | `2` |
| swap_ratio | VARCHAR | yes | as written (`1:1`, `100 : 79 : 70`) | `1:1` |
| status | VARCHAR | no | `completed` (type=1) or `in_process` (type=0) | `completed` |
| status_code | INTEGER | yes | sharesansar `statusid` | `1` |
| action | VARCHAR | no | `merger`, `acquisition`, `unknown` (sharesansar `action` 1/0/empty) | `merger` |
| sector | VARCHAR | yes | sharesansar sector name | `Finance` |
| agreement_date | DATE | yes | MoU date | `2025-07-20` |
| approval_date | DATE | yes | transaction date | `2026-05-01` |
| final_date | DATE | yes | completion/final approval | `2004-04-02` |
| joint_trading_date | DATE | yes | always null, the source has no such date | `null` |
| joint_trading_flag | INTEGER | yes | `tradingid` (0/1) | `1` |
| source | VARCHAR | no | `sharesansar` | `sharesansar` |
| ingested_at | TIMESTAMP | no | UTC | `2026-10-06T15:30:00Z` |
- PK `(new_symbol, merged_names, status)`. Stored at `data/clean/mergers/data.parquet`; raw cache `data/raw/sharesansar/merger-acquisition_type<N>.json`. 198 rows = 194 completed + 4 in process; the in-process rows carry no company row at all, so their symbol/name are null.
- Map: sharesansar `GET /merger-acquisition?type=1|0`, `companies` split on `&`/`and` (sharesansar writes both, sometimes double-escaped as `&amp;nbsp;`), `discmpname`/`company` for the surviving company.
- Cross-check vs `symbol_history`: only NIMB is there, so 193 completed mergers are missing from it (new symbol, participants, swap ratio, final date all available here). A later step must fill `symbol_history`; this step does not touch it.
## 17. proposed_dividends — announced/proposed dividends; grain: one symbol × fiscal year
| name | type | null | description | example |
|---|---|---|---|---|
| symbol | VARCHAR | no | PK part | `MKCL` |
| fiscal_year | VARCHAR | no | PK part, sharesansar's Bikram year (`2081/2082`) | `2081/2082` |
| company_name | VARCHAR | yes | legal name | `Muktinath Krishi Company Limited` |
| cash_pct | DOUBLE | yes | cash dividend % | `0.42` |
| bonus_pct | DOUBLE | yes | bonus share % | `8.0` |
| total_pct | DOUBLE | yes | total % | `8.42` |
| announcement_date | DATE | yes | board announcement | `2025-10-12` |
| book_close_date | DATE | yes | from `bookclose_date` (`2025-10-31 [Closed]`) | `2025-10-31` |
| book_close_state | VARCHAR | yes | the bracketed state, e.g. `Closed` | `Closed` |
| bonus_listing_date | DATE | yes | bonus share listing | `2025-12-29` |
| distribution_date | DATE | yes | distribution date | `2026-01-20` |
| published_date | DATE | yes | when sharesansar published the row | `2026-10-05` |
| close_price | DOUBLE | yes | close price on the day of the row | `780.0` |
| status_code | INTEGER | yes | sharesansar `status` (1 published, -1 proposed) | `1` |
| source | VARCHAR | no | `sharesansar` | `sharesansar` |
| ingested_at | TIMESTAMP | no | UTC | `2026-10-06T15:30:00Z` |
- PK `(symbol, fiscal_year)`. Stored at `data/clean/proposed_dividends/data.parquet`; raw cache `data/raw/sharesansar/proposed-dividend_typeLATEST.json`. 179 rows = the latest two fiscal years (2081/2082: 96, 2082/2083: 83).
- Map: sharesansar `GET /proposed-dividend?type=LATEST` (`type=YEARWISE&year=2081/2082` returns 0 rows, so only LATEST is used).
- Cross-check vs `dividends`: for 2082/2083 both tables have 85 rows and the 5 spot-checked symbols match on bonus and cash % exactly.
## Open decisions (deferred)
- Corporate-action dedup across yonepse/merolagani/sharesansar needs an ID scheme; proposed PK may collide on re-opened issues. Low priority, deferred.
