# NEPSE data tables

Quick reference: every table, its columns and 3 real example rows (snapshot 2026-10-05; samples prefer NABIL, NICA, EBL and the latest dates).
The formal rules (keys, checks, source mappings) live in `docs/SCHEMA.md`. Live data: MotherDuck database `nepse` (all tables except `floorsheet` and `ingest_log`); full floorsheet on B2 as monthly Parquet.

## Index

- **Trades:** [`floorsheet`](#floorsheet) (102,337,948), [`floorsheet_daily_totals`](#floorsheet_daily_totals) (5,304), [`market_summary_daily`](#market_summary_daily) (232), [`brokers`](#brokers) (92)
- **Prices:** [`indices_daily`](#indices_daily) (51,964), [`ohlcv_daily`](#ohlcv_daily) (645,937), [`ohlcv_adjusted`](#ohlcv_adjusted) (645,937), [`adjustment_factors`](#adjustment_factors) (1,948), [`ohlcv_floorsheet`](#ohlcv_floorsheet) (583,900), [`ohlcv_adjusted_ref`](#ohlcv_adjusted_ref) (590,847), [`ohlcv_disagreements`](#ohlcv_disagreements) (132,111)
- **Companies & fundamentals:** [`companies`](#companies) (905), [`fundamentals_quarterly`](#fundamentals_quarterly) (4,281), [`dividends`](#dividends) (2,492), [`corporate_actions`](#corporate_actions) (1,940), [`proposed_dividends`](#proposed_dividends) (179), [`share_issues`](#share_issues) (815), [`mergers`](#mergers) (198), [`symbol_history`](#symbol_history) (1)
- **Calendar & pipeline:** [`nepse_holidays`](#nepse_holidays) (1,886), [`ingest_log`](#ingest_log) (3,895)

## Trades

<a id="floorsheet"></a>
### floorsheet

Every single trade on NEPSE: who bought, who sold, how many shares, at what price. Sample rows are from 2026-10-05.

- **One row per:** one trade
- **Rows:** 102,337,948
- **Stored in:** Local · B2 (monthly files) — too big for MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `contract_id` | VARCHAR | PK, composite code not number |
| `trade_date` | DATE | AD |
| `trade_time` | TIME | null when source lacks it |
| `symbol` | VARCHAR |  |
| `buyer_broker` | VARCHAR | broker id or dealer code (58, D01) |
| `seller_broker` | VARCHAR | broker id or dealer code |
| `quantity` | BIGINT | whole units only; fractions rejected |
| `rate` | DECIMAL(12,2) | NPR, exact (summed/compared) |
| `amount` | DECIMAL(18,2) | NPR |
| `source` | VARCHAR |  |
| `ingested_at` | TIMESTAMP WITH TIME ZONE | UTC |

Example rows:

| contract_id | trade_date | trade_time | symbol | buyer_broker | seller_broker | quantity | rate | amount | source | ingested_at |
|---|---|---|---|---|---|---|---|---|---|---|
| 2026100501007125 | 2026-10-05 | 14:51:23.607742 | NICA | 64 | 75 | 50 | 308.50 | 15425.00 | sharehub | 2026-10-05 16:46:24.418988+05:45 |
| 2026100501007457 | 2026-10-05 | 14:57:06.617319 | NABIL | 58 | 13 | 100 | 527.60 | 52760.00 | sharehub | 2026-10-05 16:46:24.418988+05:45 |
| 2026100501006234 | 2026-10-05 | 14:31:52.065795 | NABIL | 58 | 49 | 40 | 526.30 | 21052.00 | sharehub | 2026-10-05 16:46:24.418988+05:45 |

<a id="floorsheet_daily_totals"></a>
### floorsheet_daily_totals

The totals each website reports for a day (trades, shares, amount). Used to check that our floorsheet for that day is complete.

- **One row per:** one row per (source, day)
- **Rows:** 5,304
- **Stored in:** Local · B2 · MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `source` | VARCHAR | PK part: merolagani, sharehub or nepsetrading |
| `trade_date` | DATE | PK part |
| `trades` | INTEGER | reported number of transactions (0 on no-trade days) |
| `quantity` | BIGINT | reported total quantity |
| `amount` | DECIMAL(18,2) | reported total amount |
| `fetched_at` | TIMESTAMP WITH TIME ZONE | UTC |

Example rows:

| source | trade_date | trades | quantity | amount | fetched_at |
|---|---|---|---|---|---|
| nepsetrading | 2026-10-05 | 44777 | 9003388 | 3279509836.32 | 2026-10-05 16:41:33.486694+05:45 |
| sharehub | 2026-10-05 | 44777 | 9003388 | 3279509836.32 | 2026-10-05 16:41:30.164407+05:45 |
| sharehub | 2026-10-04 | 0 | 0 | 0.00 | 2026-10-05 16:41:30.164407+05:45 |

<a id="market_summary_daily"></a>
### market_summary_daily

NEPSE's own daily summary: turnover, shares, transactions, scrips and (only for days we snapshotted ourselves) market and float market cap. Backfill is 1 year; the cap columns fill in from now on.

- **One row per:** one trade date
- **Rows:** 232 (2025-10-07 .. 2026-10-05)
- **Stored in:** Local (B2 · MotherDuck on publish)

| Column | Type | Meaning |
|---|---|---|
| `trade_date` | DATE | PK |
| `turnover` | DECIMAL(18,2) | Total Turnover, NPR |
| `traded_shares` | BIGINT | Total Traded Shares |
| `transactions` | INTEGER | Total Transactions |
| `scrips_traded` | INTEGER | Total Scrips Traded |
| `market_cap` | DECIMAL(20,2) | Total Market Capitalization; null for backfilled days |
| `float_market_cap` | DECIMAL(20,2) | Total Float Market Capitalization; null for backfilled days |
| `source` | VARCHAR | `nepalstock` |
| `fetched_at` | TIMESTAMP WITH TIME ZONE | UTC |

Example rows:

| trade_date | turnover | traded_shares | transactions | scrips_traded | market_cap | float_market_cap | source | fetched_at |
|---|---|---|---|---|---|---|---|---|
| 2026-10-05 | 3279509836.32 | 9003388 | 44777 | 359 | 4415138034376.50 | 1496084453662.90 | nepalstock | 2026-10-05 22:40:40.25234+05:45 |
| 2026-10-02 | 4293774181.11 | 11912550 | 43685 | 356 | null | null | nepalstock | 2026-10-06 00:05:11.501103+05:45 |
| 2026-10-01 | 4891876325.04 | 12065555 | 51745 | 353 | null | null | nepalstock | 2026-10-06 00:05:11.501103+05:45 |

<a id="brokers"></a>
### brokers

The broker list: broker number and name (dealer codes like D01 included).

- **One row per:** one broker
- **Rows:** 92
- **Stored in:** Local · B2 · MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `broker_id` | VARCHAR | PK: numeric id or dealer code |
| `name` | VARCHAR |  |
| `active` | BOOLEAN | seen in last year |
| `ingested_at` | TIMESTAMP WITH TIME ZONE | UTC |

Example rows:

| broker_id | name | active | ingested_at |
|---|---|---|---|
| 94 | K.B.L. Securities Limited | true | 2026-10-05 16:41:11.67361+05:45 |
| 25 | Sweta Securities Private Limited | true | 2026-10-05 16:41:11.67361+05:45 |
| 48 | Trishakti Securities Public Limited | true | 2026-10-05 16:41:11.67361+05:45 |

## Prices

<a id="ohlcv_daily"></a>
### ohlcv_daily

Daily open, high, low, close and volume per symbol, unadjusted (as traded). 1995 to today.

- **One row per:** symbol×day, raw unadjusted
- **Rows:** 645,937
- **Stored in:** Local · B2 · MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `symbol` | VARCHAR | PK part |
| `trade_date` | DATE | PK part |
| `open` | DOUBLE | NPR raw |
| `high` | DOUBLE | NPR raw |
| `low` | DOUBLE | NPR raw |
| `close` | DOUBLE | NPR raw |
| `prev_close` | DOUBLE | null if unknown |
| `volume` | BIGINT | units |
| `turnover` | DOUBLE | NPR |
| `trades` | INTEGER | count |
| `source` | VARCHAR |  |
| `ingested_at` | TIMESTAMP WITH TIME ZONE | UTC |
| `ohlc_valid` | BOOLEAN | range check on raw OHLC |
| `open_fixed` | DOUBLE | drawable open (rule below) |
| `open_fixed_source` | VARCHAR | raw/floorsheet/clamped |

Example rows:

| symbol | trade_date | open | high | low | close | prev_close | volume | turnover | trades | source | ingested_at | ohlc_valid | open_fixed | open_fixed_source |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| EBL | 2026-10-05 | 700.0 | 700.0 | 695.2 | 695.3 | 700.0 | 25476 | 17783447.3 | 185 | sharehub | 2026-10-05 17:00:19.599644+05:45 | true | 700.0 | raw |
| NICA | 2026-10-05 | 310.0 | 312.0 | 307.2 | 308.0 | 309.3 | 38436 | 11858804.4 | 212 | sharehub | 2026-10-05 17:00:19.599644+05:45 | true | 310.0 | raw |
| NABIL | 2026-10-05 | 530.0 | 530.5 | 526.0 | 527.3 | 528.7 | 53979 | 28491286.4 | 421 | sharehub | 2026-10-05 17:00:19.599644+05:45 | true | 530.0 | raw |

<a id="ohlcv_adjusted"></a>
### ohlcv_adjusted

Daily prices adjusted for bonus and rights issues, so charts have no artificial drops. Same columns as ohlcv_daily plus the factor used.

- **One row per:** symbol × day
- **Rows:** 645,937
- **Stored in:** Local · B2 · MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `symbol` | VARCHAR |  |
| `trade_date` | DATE |  |
| `open` | DOUBLE |  |
| `high` | DOUBLE |  |
| `low` | DOUBLE |  |
| `close` | DOUBLE |  |
| `prev_close` | DOUBLE |  |
| `volume` | DOUBLE |  |
| `turnover` | DOUBLE |  |
| `trades` | DOUBLE |  |
| `source` | VARCHAR |  |
| `ingested_at` | TIMESTAMP WITH TIME ZONE |  |
| `ohlc_valid` | BOOLEAN |  |
| `open_fixed` | DOUBLE |  |
| `open_fixed_source` | VARCHAR |  |
| `adjustment_factor` | DOUBLE |  |

Example rows:

| symbol | trade_date | open | high | low | close | prev_close | volume | turnover | trades | source | ingested_at | ohlc_valid | open_fixed | open_fixed_source | adjustment_factor |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| EBL | 2026-10-05 | 700.0 | 700.0 | 695.2 | 695.3 | 700.0 | 25476.0 | 17783447.3 | 185.0 | sharehub | 2026-10-05 17:00:19.599644+05:45 | true | 700.0 | raw | 1.0 |
| NABIL | 2026-10-05 | 530.0 | 530.5 | 526.0 | 527.3 | 528.7 | 53979.0 | 28491286.4 | 421.0 | sharehub | 2026-10-05 17:00:19.599644+05:45 | true | 530.0 | raw | 1.0 |
| NICA | 2026-10-05 | 310.0 | 312.0 | 307.2 | 308.0 | 309.3 | 38436.0 | 11858804.4 | 212.0 | sharehub | 2026-10-05 17:00:19.599644+05:45 | true | 310.0 | raw | 1.0 |

<a id="adjustment_factors"></a>
### adjustment_factors

One row per price-adjustment event (bonus, rights or unknown cause). Factor turns an unadjusted price into an adjusted one.

- **One row per:** symbol × ex_date
- **Rows:** 1,948
- **Stored in:** Local · B2 · MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `symbol` | VARCHAR |  |
| `ex_date` | DATE |  |
| `factor` | DOUBLE |  |
| `cause` | VARCHAR |  |
| `source` | VARCHAR |  |
| `book_close_date` | DATE |  |
| `bonus_pct` | DOUBLE |  |
| `built_at` | TIMESTAMP WITH TIME ZONE |  |

Example rows:

| symbol | ex_date | factor | cause | source | book_close_date | bonus_pct | built_at |
|---|---|---|---|---|---|---|---|
| NABIL | 2026-09-30 | 1.0500037122280794 | unknown | nepsetrading+ohlcv_daily | *null* | *null* | 2026-10-05 17:51:07.736181+05:45 |
| EBL | 2026-09-17 | 1.0499992688027378 | unknown | nepsetrading+ohlcv_daily | *null* | *null* | 2026-10-05 17:51:07.736181+05:45 |
| EBL | 2025-10-12 | 1.0599963772479795 | unknown | nepsetrading+ohlcv_daily | *null* | *null* | 2026-10-05 17:51:07.736181+05:45 |

<a id="ohlcv_floorsheet"></a>
### ohlcv_floorsheet

Daily OHLCV computed from our own floorsheet (OHLC from lots of 10+ shares). Fills delisted symbols and checks the sources.

- **One row per:** symbol × day
- **Rows:** 583,900
- **Stored in:** Local · B2 · MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `symbol` | VARCHAR |  |
| `trade_date` | DATE |  |
| `volume` | BIGINT |  |
| `turnover` | DOUBLE |  |
| `trades` | INTEGER |  |
| `open` | DOUBLE |  |
| `high` | DOUBLE |  |
| `low` | DOUBLE |  |
| `close` | DOUBLE |  |
| `ingested_at` | TIMESTAMP WITH TIME ZONE |  |

Example rows:

| symbol | trade_date | volume | turnover | trades | open | high | low | close | ingested_at |
|---|---|---|---|---|---|---|---|---|---|
| EBL | 2026-10-05 | 25476 | 17783447.3 | 185 | 700.0 | 700.0 | 695.2 | 695.3 | 2026-10-05 17:00:19.599644+05:45 |
| NABIL | 2026-10-05 | 53979 | 28491286.4 | 421 | 530.0 | 530.5 | 526.0 | 527.3 | 2026-10-05 17:00:19.599644+05:45 |
| NICA | 2026-10-05 | 38436 | 11858804.4 | 212 | 310.0 | 312.0 | 307.2 | 308.0 | 2026-10-05 17:00:19.599644+05:45 |

<a id="ohlcv_adjusted_ref"></a>
### ohlcv_adjusted_ref

nepsetrading's own adjusted prices, kept only to cross-check ours.

- **One row per:** symbol × day
- **Rows:** 590,847
- **Stored in:** Local · B2 · MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `symbol` | VARCHAR |  |
| `trade_date` | DATE |  |
| `adj_open` | DOUBLE |  |
| `adj_high` | DOUBLE |  |
| `adj_low` | DOUBLE |  |
| `adj_close` | DOUBLE |  |
| `adj_volume` | DOUBLE |  |
| `ingested_at` | TIMESTAMP WITH TIME ZONE |  |

Example rows:

| symbol | trade_date | adj_open | adj_high | adj_low | adj_close | adj_volume | ingested_at |
|---|---|---|---|---|---|---|---|
| EBL | 2026-10-05 | 700.0 | 700.0 | 695.2 | 695.3 | 25463.0 | 2026-10-05 17:00:19.599644+05:45 |
| NABIL | 2026-10-05 | 530.0 | 530.5 | 526.0 | 527.3 | 53927.0 | 2026-10-05 17:00:19.599644+05:45 |
| NICA | 2026-10-05 | 310.0 | 312.0 | 307.2 | 308.0 | 38424.0 | 2026-10-05 17:00:19.599644+05:45 |

<a id="ohlcv_disagreements"></a>
### ohlcv_disagreements

Days where the price sources disagree on a value (open, high, low, close, volume). For auditing.

- **One row per:** symbol × day × field
- **Rows:** 132,111
- **Stored in:** Local · B2 · MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `symbol` | VARCHAR |  |
| `trade_date` | DATE |  |
| `field` | VARCHAR |  |
| `values` | VARCHAR |  |
| `ingested_at` | TIMESTAMP WITH TIME ZONE |  |

Example rows:

| symbol | trade_date | field | values | ingested_at |
|---|---|---|---|---|
| NABIL | 2026-07-17 | volume | {"sharehub": 20.0, "floorsheet": 66735… | *null* |
| NICA | 2026-07-17 | volume | {"sharehub": 30.0, "floorsheet": 43198… | *null* |
| NABIL | 2026-07-14 | volume | {"sharehub": 10.0, "floorsheet": 76835… | *null* |

<a id="indices_daily"></a>
### indices_daily

The market itself: daily OHLC, turnover, volume and transactions for NEPSE, the Sensitive / Float / Sensitive Float indices and the 13 sector sub-indices. NEPSE goes back to 1997-07-20, the sub-indices to 2011 (later for the newer ones); turnover exists from 2016-10-06.

- **One row per:** index×day
- **Rows:** 51,964
- **Stored in:** Local · B2 · MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `index_name` | VARCHAR | PK part: NEPSE, SENSITIVE, FLOAT, SENFLOAT + BANKING, DEVBANK, FINANCE, HOTELS, HYDROPOWER, INVESTMENT, LIFEINSU, MANUFACTURE, MICROFINANCE, MUTUAL, NONLIFEINSU, OTHERS, TRADING |
| `trade_date` | DATE | PK part |
| `open` | DOUBLE | index points |
| `high` | DOUBLE | index points |
| `low` | DOUBLE | index points |
| `close` | DOUBLE | index points |
| `prev_close` | DOUBLE | previous session's close (null before 2011 / unknown) |
| `turnover` | DOUBLE | NPR (our own totals; null before 2016-10-06) |
| `volume` | BIGINT | shares (our own totals; null before 2016-10-06) |
| `transactions` | INTEGER | trade count (our own totals; null before 2016-10-06) |
| `index_id` | INTEGER | nepalstock index id; joins `sectors.nepse_index_id` |
| `is_sub_index` | BOOLEAN | false for the 4 main indices |
| `source` | VARCHAR | per field, e.g. `ohlc=nepsetrading,turnover=floorsheet_totals,prev_close=nepsetrading` |
| `ingested_at` | TIMESTAMP WITH TIME ZONE | UTC |

Example rows:

| index_name | trade_date | open | high | low | close | prev_close | turnover | volume | transactions | index_id | is_sub_index | source | ingested_at |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| NEPSE | 2026-10-05 | 2586.23 | 2586.23 | 2558.35 | 2566.76 | 2587.25 | 3279509836.32 | 9003388 | 44777 | 58 | false | ohlc=nepsetrading,turnover=floorsheet_totals,prev_close=nepsetrading | 2026-10-06 00:51:25.137898+05:45 |
| NEPSE | 2026-10-02 | 2592.26 | 2600.47 | 2582.36 | 2587.25 | 2599.15 | 4293774181.11 | 11912550 | 43685 | 58 | false | ohlc=nepsetrading,turnover=floorsheet_totals,prev_close=nepsetrading | 2026-10-06 00:51:25.137898+05:45 |
| NEPSE | 2026-10-01 | 2597.55 | 2605.72 | 2589.12 | 2599.15 | 2598.89 | 4891876325.04 | 12065555 | 51745 | 58 | false | ohlc=nepsetrading,turnover=floorsheet_totals,prev_close=nepsetrading | 2026-10-06 00:51:25.137898+05:45 |

Turnover/volume/transactions come from our own data, not from sharehub's index series (which serves intraday snapshots on some days): NEPSE from `floorsheet_daily_totals` (`turnover=floorsheet_totals`) and the sub-indices from our own floorsheet, equity only (`turnover=own_floorsheet`). `SENSITIVE`/`FLOAT`/`SENFLOAT` and the sub-index days before 2023-06-27 (our floorsheet has gaps there) keep sharehub's values, and everything before 2016-10-06 is null. See `docs/SCHEMA.md` §5.

## Companies & fundamentals

<a id="companies"></a>
### companies

Every symbol ever listed, including delisted ones: name, sector, type, shares, capital and status.

- **One row per:** one row per symbol ever listed (incl. delisted/merged)
- **Rows:** 905
- **Stored in:** Local · B2 · MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `symbol` | VARCHAR | PK, NEPSE ticker |
| `name` | VARCHAR |  |
| `sector` | VARCHAR | NEPSE sector |
| `instrument_type` | VARCHAR | equity/mutual_fund/debenture/promoter/preferred |
| `sector_id` | BIGINT | issuer sector, FK -> sectors.sector_id (null = unknown) |
| `security_class` | VARCHAR | equity/promoter_share/mutual_fund/debenture/preference_share |
| `listed_shares` | BIGINT | units listed |
| `paid_up_capital` | DECIMAL(18,2) | NPR |
| `face_value` | DOUBLE | NPR per share |
| `listing_date` | DATE | AD |
| `status` | VARCHAR | active/suspended/delisted/merged |
| `nepse_security_id` | BIGINT | NEPSE id (NABIL=131) |
| `updated_at` | TIMESTAMP WITH TIME ZONE | source refresh, UTC |
| `source` | VARCHAR | winner source |
| `ingested_at` | TIMESTAMP WITH TIME ZONE | UTC |

Example rows:

| symbol | name | sector | instrument_type | sector_id | security_class | listed_shares | paid_up_capital | face_value | listing_date | status | nepse_security_id | updated_at | source | ingested_at |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| EBL | Everest Bank Limited | Commercial Banks | equity | 37 | equity | 144074444 | 14407444800.00 | 100.0 | *null* | active | 137 | 2026-10-05 17:45:39.916042+05:45 | merolagani | 2026-10-05 17:45:39.916042+05:45 |
| NABIL | Nabil Bank Limited | Commercial Banks | equity | 37 | equity | 284098468 | 28409846850.00 | 100.0 | *null* | active | 131 | 2026-10-05 17:45:39.916042+05:45 | merolagani | 2026-10-05 17:45:39.916042+05:45 |
| NICA | NIC Asia Bank Ltd. | Commercial Banks | equity | 37 | equity | 149175669 | 14917566922.00 | 100.0 | *null* | active | 139 | 2026-10-05 17:45:39.916042+05:45 | merolagani | 2026-10-05 17:45:39.916042+05:45 |

<a id="sectors"></a>
### sectors

The official NEPSE sectors (12 issuer sectors from nepalstock) plus the four extra trading classes shown in trade stats but not in nepalstock's sector list (mutual fund, debenture, promoter share, preference share). A sub-index exists only for issuer sectors and mutual funds.

- **One row per:** one sector or trading class
- **Rows:** 16
- **Stored in:** Local · B2 · MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `sector_id` | BIGINT | PK: nepalstock id 37–52; 900+ for the extra classes |
| `name` | VARCHAR | official name, e.g. 'Non Life Insurance' |
| `regulator` | VARCHAR | e.g. 'Nepal Rastra Bank'; null for the extra classes |
| `is_issuer_sector` | BOOLEAN | false for mutual fund/debenture/promoter/preference |
| `sub_index_name` | VARCHAR | e.g. 'BANKING'; null for debenture/promoter/preference |
| `nepse_index_id` | BIGINT | nepalstock index id, null if no sub-index |
| `sharehub_index_id` | BIGINT | sharehub index id, null if no sub-index |
| `ingested_at` | TIMESTAMP WITH TIME ZONE | UTC |

Example rows:

| sector_id | name | regulator | is_issuer_sector | sub_index_name | nepse_index_id | sharehub_index_id | ingested_at |
|---|---|---|---|---|---|---|---|
| 37 | Commercial Banks | Nepal Rastra Bank | true | BANKING | 51 | 5 | 2026-10-05 17:44:27.209128+05:45 |
| 41 | Hydro Power | Nepal Hydropower Board | true | HYDROPOWER | 54 | 8 | 2026-10-05 17:44:27.209128+05:45 |
| 900 | Mutual Fund | *null* | false | MUTUAL | 66 | 16 | 2026-10-05 17:44:27.209128+05:45 |

<a id="fundamentals_quarterly"></a>
### fundamentals_quarterly

Quarterly results per company: EPS, book value, profit, ratios (ROE, P/E, P/B) and bank figures (NPL, CAR, deposits, loans).

- **One row per:** symbol×fiscal_year×quarter
- **Rows:** 4,281
- **Stored in:** Local · B2 · MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `symbol` | VARCHAR | PK part |
| `fiscal_year` | VARCHAR | PK part, BS |
| `quarter` | SMALLINT | PK part 1–4 |
| `fy_start_date` | DATE | AD, via nepali-datetime |
| `eps` | DOUBLE | reported for qtr |
| `eps_annualized` | DOUBLE | run-rate: cumulative profit ÷ shares × 4/Q (yonepse, merolagani) |
| `eps_ttm` | DOUBLE | true trailing 12 months (nepsealpha eps_ttm) |
| `bvps` | DOUBLE | book value/share |
| `net_profit` | DECIMAL(18,2) | NPR |
| `revenue` | DECIMAL(18,2) | operating income |
| `reserves` | DECIMAL(18,2) | NPR |
| `paid_up_capital` | DECIMAL(18,2) | NPR |
| `roe` | DOUBLE | percent units |
| `roa` | DOUBLE | percent units |
| `pe` | DOUBLE | × |
| `pb` | DOUBLE | × |
| `npl` | DOUBLE | bank-only % |
| `car` | DOUBLE | bank-only % |
| `cd_ratio` | DOUBLE | bank-only % |
| `net_interest_income` | DECIMAL(18,2) | bank-only NPR |
| `deposits` | DECIMAL(18,2) | bank-only NPR |
| `loans` | DECIMAL(18,2) | bank-only NPR |
| `base_rate` | DOUBLE | bank-only % |
| `spread` | DOUBLE | bank-only % |
| `report_published_date` | DATE | submitted_date AD |
| `source` | VARCHAR | winner |
| `profit_suspect` | BOOLEAN |  |
| `ingested_at` | TIMESTAMP WITH TIME ZONE | UTC |

Example rows:

| symbol | fiscal_year | quarter | fy_start_date | eps | eps_annualized | eps_ttm | bvps | net_profit | revenue | reserves | paid_up_capital | roe | roa | pe | pb | npl | car | cd_ratio | net_interest_income | deposits | loans | base_rate | spread | report_published_date | source | profit_suspect | ingested_at |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| EBL | 082-083 | 1 | 2025-07-16 | 36.44 | 36.44 | 36.218664493253 | 229.72878517916428 | 1179274000.00 | 20746439000.00 | *null* | 12944694268.00 | 16.2218 | 1.4884 | 17.57 | *null* | *null* | *null* | *null* | *null* | *null* | *null* | *null* | *null* | 2025-11-16 | yonepse | false | 2026-10-05 17:46:23.832017+05:45 |
| EBL | 082-083 | 2 | 2025-07-16 | 30.86 | 30.86 | 36.151754292311 | 223.84993549306435 | 2117116000.00 | 20696525000.00 | *null* | 13721375924.00 | 15.7897 | 1.4131 | 21.39 | *null* | *null* | *null* | *null* | *null* | *null* | *null* | *null* | *null* | 2026-02-03 | yonepse | false | 2026-10-05 17:46:23.832017+05:45 |
| EBL | 082-083 | 3 | 2025-07-16 | 32.35 | 32.35 | 34.907906702133 | 232.63823246422754 | 1212200000.00 | 20377236000.00 | *null* | 13721375924.00 | 14.8411 | 1.3166 | 21.58 | *null* | *null* | *null* | *null* | *null* | *null* | *null* | *null* | *null* | 2026-04-29 | yonepse | false | 2026-10-05 17:46:23.832017+05:45 |

<a id="dividends"></a>
### dividends

Dividends per company and fiscal year: cash %, bonus %, book-close date.

- **One row per:** symbol×fiscal_year×payout
- **Rows:** 2,492
- **Stored in:** Local · B2 · MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `symbol` | VARCHAR | PK part |
| `fiscal_year` | VARCHAR | PK part 082-083 |
| `seq` | SMALLINT | PK part, payout # in FY, default 1 |
| `cash_pct` | DOUBLE | % |
| `bonus_pct` | DOUBLE | % |
| `total_pct` | DOUBLE | % |
| `announcement_date` | DATE | AD |
| `agm_date` | DATE | AD |
| `book_close_date` | DATE | AD |
| `status` | VARCHAR | proposed/approved/distributed |
| `source` | VARCHAR |  |
| `ingested_at` | TIMESTAMP WITH TIME ZONE | UTC |

Example rows:

| symbol | fiscal_year | seq | cash_pct | bonus_pct | total_pct | announcement_date | agm_date | book_close_date | status | source | ingested_at |
|---|---|---|---|---|---|---|---|---|---|---|---|
| NABIL | 081-082 | 1 | 12.5 | 0.0 | 12.5 | 2025-12-07 | *null* | 2025-12-31 | approved | yonepse | 2026-10-05 17:42:55.79923+05:45 |
| EBL | 081-082 | 1 | 14.0 | 6.0 | 20.0 | 2025-09-04 | *null* | 2025-10-10 | approved | yonepse | 2026-10-05 17:42:55.79923+05:45 |
| NABIL | 080-081 | 1 | 10.0 | *null* | 10.0 | 2024-10-30 | *null* | 2024-11-25 | approved | yonepse | 2026-10-05 17:42:55.79923+05:45 |

<a id="corporate_actions"></a>
### corporate_actions

Bonus shares, rights issues and similar events, with ratio and dates. Used to adjust prices.

- **One row per:** one issue event
- **Rows:** 1,940
- **Stored in:** Local · B2 · MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `symbol` | VARCHAR | PK part |
| `action_type` | VARCHAR | PK part: right/ipo/fpo/auction/debenture |
| `open_date` | DATE | PK part |
| `ratio` | VARCHAR | e.g. |
| `price` | DOUBLE | NPR (premium incl.) |
| `units` | BIGINT |  |
| `close_date` | DATE |  |
| `book_close_date` | DATE |  |
| `source` | VARCHAR |  |
| `ingested_at` | TIMESTAMP WITH TIME ZONE | UTC |

Example rows:

| symbol | action_type | open_date | ratio | price | units | close_date | book_close_date | source | ingested_at |
|---|---|---|---|---|---|---|---|---|---|
| EBL | bonus | 2025-10-10 | 1:0.0600 | *null* | *null* | *null* | 2025-10-10 | yonepse | 2026-10-05 17:42:56.023837+05:45 |
| EBL | bonus | 2024-09-24 | 1:0.1000 | *null* | *null* | *null* | 2024-09-24 | yonepse | 2026-10-05 17:42:56.023837+05:45 |
| EBL | bonus | 2023-10-03 | 1:0.1000 | *null* | *null* | *null* | 2023-10-03 | yonepse | 2026-10-05 17:42:56.023837+05:45 |

<a id="symbol_history"></a>
### symbol_history

Symbol renames and mergers (e.g. NIB became NIMB on 2023-02-23).

- **One row per:** one event
- **Rows:** 1
- **Stored in:** Local · B2 · MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `old_symbol` | VARCHAR | PK part (illustrative) |
| `new_symbol` | VARCHAR | PK part (illustrative) |
| `effective_date` | DATE | PK part, AD |
| `event_type` | VARCHAR | rename/merger/acquisition/split |
| `ratio` | VARCHAR | swap, e.g. |
| `source` | VARCHAR |  |
| `ingested_at` | TIMESTAMP WITH TIME ZONE | UTC |

Example rows:

| old_symbol | new_symbol | effective_date | event_type | ratio | source | ingested_at |
|---|---|---|---|---|---|---|
| NIB | NIMB | 2023-02-23 | rename | *null* | floorsheet | 2026-09-24 11:20:34.777432+05:45 |

<a id="share_issues"></a>
### share_issues

Every share issue sharesansar lists: IPO, FPO, rights, mutual fund and auction issues, with the dates, units, price and issue manager. Rights book-close dates are filled from ShareHub announcements where a source states one.

- **One row per:** one issue
- **Rows:** 815 (right 322, ipo 268, auction 124, mutual_fund 77, fpo 23, other 1)
- **Stored in:** Local (B2 · MotherDuck on publish)

| Column | Type | Meaning |
|---|---|---|
| `symbol` | VARCHAR | PK part |
| `issue_type` | VARCHAR | PK part: ipo, fpo, right, mutual_fund, auction, other |
| `company_name` | VARCHAR | legal name |
| `share_type` | VARCHAR | sharesansar's share class text |
| `company_id` | BIGINT | sharesansar company id |
| `units` | DOUBLE | total units issued |
| `price` | DOUBLE | issue price NPR |
| `price_low` | DOUBLE | auction price range low |
| `price_high` | DOUBLE | auction price range high |
| `ratio` | VARCHAR | rights only, as written, e.g. 1:0.56621279 |
| `open_date` | DATE | PK part: subscription opens (null while only announced) |
| `close_date` | DATE | subscription closes |
| `extended_close_date` | DATE | later closing date when the issue is listed twice |
| `book_close_date` | DATE | rights record date (only 0-60 days before `open_date`) |
| `book_close_raw` | VARCHAR | that date as written, `4/27/2082 BS` when Bikram Sambat |
| `final_date` | DATE | allotment / final date |
| `listing_date` | DATE | NEPSE listing date |
| `announcement_date` | DATE | from the announcement url slug |
| `issue_manager` | VARCHAR | underwriter / issue manager |
| `status` | VARCHAR | announced/upcoming/open/closed/allocated/listed |
| `status_code` | INTEGER | sharesansar raw status (-2 announced, 1 otherwise) |
| `right_eligibility_url` | VARCHAR | eligibility notice link |
| `announcement_url` | VARCHAR | offer letter / result announcement |
| `source` | VARCHAR | sharesansar |
| `ingested_at` | TIMESTAMP WITH TIME ZONE | UTC |

Example rows:

| symbol | issue_type | ratio | units | price | open_date | close_date | book_close_date | book_close_raw | status | issue_manager | ingested_at |
|---|---|---|---|---|---|---|---|---|---|---|---|
| HPPL | right | 1:0.5 | 5327085.0 | 100.0 | 2026-04-30 | 2026-05-20 | 2026-03-24 | 3/24/2026 | listed | Global IME Capital Limited | 2026-10-06 02:11:31.095974+05:45 |
| CITY | right | 1:0.80 | 13392000.0 | 100.0 | 2025-09-08 | 2025-10-12 | 2025-08-12 | 4/27/2082 BS | listed | Prabhu Capital Limited | 2026-10-06 02:11:31.095974+05:45 |
| DORDI | right | 1:0.56621279 | 11938714.58 | 100.0 | *null* | *null* | *null* | *null* | announced | NIC Asia Capital Limited | 2026-10-06 02:11:31.095974+05:45 |

<a id="mergers"></a>
### mergers

Mergers and acquisitions with their participants, swap ratio and the MoU/approval/final dates. Feeds `symbol_history` (not changed here).

- **One row per:** one merger or acquisition
- **Rows:** 198 (194 completed, 4 in process)
- **Stored in:** Local (B2 · MotherDuck on publish)

| Column | Type | Meaning |
|---|---|---|
| `new_symbol` | VARCHAR | PK part: the surviving company's ticker |
| `new_name` | VARCHAR | PK part: its name |
| `merged_names` | VARCHAR | PK part: participants, ` \| ` separated |
| `status` | VARCHAR | PK part: completed / in_process |
| `merger_id` | BIGINT | sharesansar company id (null while in process) |
| `participant_count` | INTEGER | how many names in `merged_names` |
| `swap_ratio` | VARCHAR | as written, e.g. `100 : 79 : 70` |
| `status_code` | INTEGER | sharesansar `statusid` |
| `action` | VARCHAR | merger / acquisition / unknown |
| `sector` | VARCHAR | sharesansar sector name |
| `agreement_date` | DATE | MoU date |
| `approval_date` | DATE | transaction date |
| `final_date` | DATE | completion / final approval |
| `joint_trading_date` | DATE | always null (not served) |
| `joint_trading_flag` | INTEGER | `tradingid` 0/1 |
| `source` | VARCHAR | sharesansar |
| `ingested_at` | TIMESTAMP WITH TIME ZONE | UTC |

Example rows:

| new_symbol | new_name | merged_names | swap_ratio | status | agreement_date | final_date | ingested_at |
|---|---|---|---|---|---|---|---|
| CZBIL | Citizens Bank International Limited | Tinau Mission Development Bank Limited \| Citizens Bank International Limited | 100:96 | completed | 2020-10-17 | *null* | 2026-10-06 02:26:31.203127+05:45 |
| LBL | Laxmi Bank Limited | Laxmi Bank Limited \| Hisef Finance Limited | 1:1 | completed | *null* | 2004-04-02 | 2026-10-06 02:26:31.203127+05:45 |
| *null* | *null* | Muktinath Bikas Bank Limited \| Janaki Finance Company Limited \| Sindhu Bikas Bank Limited | *null* | in_process | 2026-09-04 | *null* | 2026-10-06 02:26:31.203127+05:45 |

<a id="proposed_dividends"></a>
### proposed_dividends

Proposed and announced dividends (cash, bonus) with the book close, bonus listing and distribution dates, for the latest two fiscal years.

- **One row per:** one symbol × fiscal year
- **Rows:** 179 (2081/2082: 96, 2082/2083: 83)
- **Stored in:** Local (B2 · MotherDuck on publish)

| Column | Type | Meaning |
|---|---|---|
| `symbol` | VARCHAR | PK part |
| `fiscal_year` | VARCHAR | PK part, Bikram year as written, e.g. 2082/2083 |
| `company_name` | VARCHAR | legal name |
| `cash_pct` | DOUBLE | cash dividend % |
| `bonus_pct` | DOUBLE | bonus share % |
| `total_pct` | DOUBLE | total % |
| `announcement_date` | DATE | board announcement |
| `book_close_date` | DATE | from `bookclose_date`, e.g. `2026-09-04 [Closed]` |
| `book_close_state` | VARCHAR | the bracketed state, e.g. Closed |
| `bonus_listing_date` | DATE | bonus share listing |
| `distribution_date` | DATE | distribution |
| `published_date` | DATE | when sharesansar published the row |
| `close_price` | DOUBLE | close price that day |
| `status_code` | INTEGER | sharesansar status (1 published, -1 proposed) |
| `source` | VARCHAR | sharesansar |
| `ingested_at` | TIMESTAMP WITH TIME ZONE | UTC |

Example rows:

| symbol | fiscal_year | cash_pct | bonus_pct | total_pct | announcement_date | book_close_date | bonus_listing_date | ingested_at |
|---|---|---|---|---|---|---|---|---|
| BHCL | 2082/2083 | 0.5263 | 10.0 | 10.5263 | 2026-09-17 | 2026-10-05 | *null* | 2026-10-06 02:11:31.65837+05:45 |
| AHPC | 2082/2083 | 0.263 | 5.0 | 5.263 | 2026-09-14 | 2026-09-29 | *null* | 2026-10-06 02:11:31.65837+05:45 |
| MKCL | 2081/2082 | 0.42 | 8.0 | 8.42 | 2025-10-12 | 2025-10-31 | 2025-12-29 | 2026-10-06 02:11:31.65837+05:45 |

## Calendar & pipeline

<a id="nepse_holidays"></a>
### nepse_holidays

Official NEPSE market holidays from nepalstock (2010–2027) and ShareHub (2025–2027). Used to know which days must have data.

- **One row per:** one row per (source, holiday date)
- **Rows:** 1,886
- **Stored in:** Local · B2 · MotherDuck

| Column | Type | Meaning |
|---|---|---|
| `holiday_date` | DATE | PK part |
| `description` | VARCHAR | source's text |
| `source` | VARCHAR | PK part: nepalstock or sharehub |
| `year` | INTEGER | year of the fetch (= year of holiday_date) |
| `fetched_at` | TIMESTAMP WITH TIME ZONE | UTC |

Example rows:

| holiday_date | description | source | year | fetched_at |
|---|---|---|---|---|
| 2027-04-06 | Ghode Jatra | nepalstock | 2027 | 2026-10-05 18:00:27.127094+05:45 |
| 2027-04-06 | Ghode Jatra | sharehub | 2027 | 2026-10-05 18:00:39.23262+05:45 |
| 2027-03-21 | Fagu Purnima | sharehub | 2027 | 2026-10-05 18:00:39.23262+05:45 |

<a id="ingest_log"></a>
### ingest_log

Pipeline record of every fetch: source, day, rows fetched vs expected, status.

- **One row per:** one fetch attempt
- **Rows:** 3,895
- **Stored in:** Local · B2 (pipeline bookkeeping only)

| Column | Type | Meaning |
|---|---|---|
| `source` | VARCHAR | PK part |
| `table_name` | VARCHAR | PK part |
| `partition_key` | VARCHAR | PK part: date/symbol |
| `status` | VARCHAR | pending/done/failed/partial |
| `rows_fetched` | INTEGER | actual |
| `rows_expected` | INTEGER | site total, null if none |
| `fetched_at` | TIMESTAMP WITH TIME ZONE | PK part, UTC |
| `error` | VARCHAR |  |

Example rows:

| source | table_name | partition_key | status | rows_fetched | rows_expected | fetched_at | error |
|---|---|---|---|---|---|---|---|
| akt8_tradedata | floorsheet | 2025-02-02 | done | 130913 | 130913 | 2026-09-23 15:23:01.759408+05:45 | *null* |
| akt8_tradedata | floorsheet | 2025-02-03 | done | 111918 | 111918 | 2026-09-23 15:23:01.759408+05:45 | *null* |
| akt8_tradedata | floorsheet | 2025-02-04 | done | 90202 | 90202 | 2026-09-23 15:23:01.759408+05:45 | *null* |
