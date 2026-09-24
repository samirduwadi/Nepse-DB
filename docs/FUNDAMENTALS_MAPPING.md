# Fundamentals sources mapping (probe 2026-09-23; samples in `./samples/`)

Test symbols confirmed listed: NABIL (bank), NLIC (life insurance), UPPER (hydro),
CBBL (microfinance), SHIVM (manufacturing). All 5 present in all three sources.

## 1. Merolagani `CompanyDetail.aspx?symbol=X` — dividends + latest snapshot

- Endpoints: `GET /CompanyDetail.aspx?symbol=X` (first HTML already contains
  snapshot + inline dividend/bonus/right panels). `GET /CompanyReports.aspx?type=QUARTERLY`
  is only sector/FY filters, no per-symbol figures table (see `merolagani_reports_quarterly2.html`).
- Tabs via ASP.NET postback: `POST` same URL with all `form#aspnetForm input`
  echoed + `__EVENTTARGET=ctl00$ContentPlaceHolder1$CompanyDetail1$lnk{DividendTab,
  AnnouncementTab,QuaterlyTab(note typo),HistoryTab,NewsTab}`, `__EVENTARGUMENT=''`.
  Dividend/Announcement/Quarterly POSTs returned same inline panels (no extra rows).
- Selectors: snapshot `table#accordion` th/td pairs (`EPS`, `P/E Ratio`, `Book Value`,
  `PBV`, `% Dividend`, `% Bonus`) with `<span>(FY:082-083, Q:4)</span>`;
  company info: class-only `table.table-striped` with th `Sector/Listed Shares/
  Paidup Value/Total Paidup Value`. Dividends: `tr#dividend-panel table` rows
  (`10.80%`, `(FY: 082-083)`); bonus `tr#bonus-panel`, rights `tr#right-panel`
  (`1:1`, `(FY: 080-081)`). **The panel % is the cash component only** (corrected
  2026-09-24: NABIL FY 076-077 shows 1.76% while the bonus was 33.5%); it carries
  **no book-close date**, so it cannot drive price adjustment.
- → schema: snapshot EPS/BVPS = latest quarter only → `fundamentals_quarterly`
  (latest row); panels → `dividends.cash_pct` (not a total, not split);
  split needs announcement rows (`divDividendData/divBonusData` — empty in samples,
  parser must handle empty). Rights → `corporate_actions`.
- Units/normalization: `%` as-is (percent units); FY already `082-083` form, use verbatim.
  Numbers have commas (`270,569,970.00`) → strip.
- Depth: dividend panels oldest FY per symbol: NABIL 067-068 (18 rows), NLIC 068-069
  (18), CBBL 067-068 (19), SHIVM 074-075 (11), UPPER none (never paid; right 1:1 only).
  Duplicate FY rows exist (NABIL 079-080: 11.00% + 0.00%) → use `seq` per SCHEMA.
  `bonus-panel` empty for ALL 5 symbols (even NABIL, whose 12 bonuses yonepse lists
  with book-close dates) — never trust it for the split. No quarterly EPS/BVPS
  history here.
- Rate limit: plain `requests` + browser UA, GET→POST with 2 s gaps, no 403/block.

## 2. NepseAlpha `search?q=X` — ratios + 8-quarter TTM trends

- Endpoint: `GET https://nepsealpha.com/search?q=X`; parse `#nepse_app_content[data-page]`
  (HTML-escaped Inertia JSON). Headers: plain GET + browser UA, no cookies needed;
  verified `200` (server: cloudflare), no 403. All 5 symbols sampled.
- JSON paths (`props.`): `financialsEPS.{value,fiscal_year,quarter}` → reported-quarter
  EPS; `quartesGrowths[]` filter `particulars`: `eps_ttm` → `eps_annualized`,
  `bvps` = **TOTAL book value** ÷ `masterData.shares_outstnading` → `bvps`,
  `roe_ttm`/`roa_ttm` **×100** → `roe`/`roa`, `net_profit_till_qtr`/`net_profit_ttm` →
  `net_profit`, `revenue_till_qtr`/`revenue_ttm` → `revenue`;
  `otherQuartGrowths[{pe_ratio,pb_ratio,date}]` (8 rows) → `pe`/`pb` history;
  `stock_info.funda_table.{pe_ratio,pb_ratio,roe×100,roa×100,ltp,graham_number}` →
  latest ratios; `masterData.{shares_outstnading,book_value}` + `stocksGenralInfo.*` →
  `companies`. Payout ratios present but different grain — not stored.
- Depth: exactly 8 quarters for all 5 symbols (081-082 Q1 → 082-083 Q4); no older
  quarters anywhere in props; no alternate route found.
- Gotchas: `bvps` particular is a total (NABIL Q4 66906565000 → ÷270569970 = 247.28);
  `roe_ttm` is `0` (not negative) when TTM negative (UPPER Q3/Q1); `masterData.eps`
  (=27.74 NABIL) equals latest `eps_ttm`, differs from `financialsEPS.value` (24.66).

## 3. yonepse static JSON — quarterly EPS/profit/BVPS + dividend archive

- Files (verified via GitHub API + samples): `data/company/financials.json` (5.23 MB,
  307 symbols), `data/company/profiles.json` (580 KB, 647 rows incl. delisted,
  cols incl. `id,symbol,status`; now list-of-dicts), `data/dividend/history.json`
  (175 KB, 536 symbols, 2478 recs, cols `symbol,bonus,cash,total,announce,bookclose,
  fiscalYear`), + `metadata.json`, `run_metadata.json`, `meta.json`. Mirror:
  `shubhamnpk.github.io/yonepse/...`.
- **Dividend join key (corrected 2026-09-24):** each record's `symbol` value is an
  **index into that same file's `symbols` array** (0-based), NOT `profiles.id`.
  Joining on profiles.id silently drops rows (it made NABIL look bonus-free).
- **Bonus history:** yonepse is the only source with bonus % **and** book-close date
  (NABIL: 12 bonus events back to 2012). Merolagani's `bonus-panel` is empty and its
  dividend panel lists the **cash component only** (FY 076-077 1.76% vs bonus 33.5%);
  ShareSansar shows only the latest dividend; ML/SS bonus-history pages 404.
  NABIL's FY 076-077 bonus is **33.5%** (book close 2020-12-30), which is exactly the
  ×1.335 step in the nepsetrading adjusted series.
- → schema: `reports[{quarter name→1–4, fy_nepali 2082-2083→082-083, eps, pe,
  paid_up_capital, profit→net_profit, net_worth_per_share→bvps,
  documents[0].submitted_date→report_published_date}]`; dividend rows join
  `symbols[index]` → symbol; `fiscalYear 2082/2083` → `082-083`. No bank NPL/CAR fields.
- Coverage: all 5 test symbols in financials+profiles; UPPER **absent** from dividend
  symbols (never paid — consistent). Oldest report FY: NABIL 2076-077, UPPER 2078-079;
  corpus-wide oldest mostly 2078 (138 syms), tail to 2062 (1). Annual-report rows have
  no quarter; dup rows exist (UPPER Q2 082-083 ×2, NABIL dup annuals) → dedup on
  (symbol, fy, quarter, type). One suspect row: NABIL Q1 2080-2081 profit 14.69M
  (vs billions around it) — validate profit/capital consistency.
- Freshness: commit history on 2026-09-23 shows `Update Official Market Data` every
  ~30 min; the `scraped_at 2026-09-17` snapshot was missing NABIL 082-083 10.8%
  (present on merolagani+sharesansar) — by `scraped_at 2026-09-24` it is there
  (5.00+10.8), so re-pull rather than assume a permanent gap.

## Cross-check A: last 4 quarters EPS / BVPS (ML snapshot = latest only)

NABIL — ML: 28.36 / 247.28 (082-083 Q4).
| Q | nepsealpha TTM EPS / BVPS | yonepse EPS / BVPS |
|---|---|---|
| 082-083 Q4 | 27.74 / 247.28 | 28.36 / 247.28 |
| Q3 | 31.57 / 243.30 | 33.02 / 243.30 |
| Q2 | 26.96 / 254.12 | 35.04 / 235.64 |
| Q1 | 25.24 / 240.72 | 25.49 / 240.72 |
UPPER — ML: 4.37 / 44.48 (082-083 Q4).
| Q | nepsealpha TTM EPS / BVPS | yonepse EPS / BVPS |
|---|---|---|
| 082-083 Q4 | 4.67 / 44.48 | 4.37 / 44.48 |
| Q3 | -1.03 / 46.69 | 1.35 / 46.69 |
| Q2 | 2.32 / 50.04 | 4.71 / 50.04 |
| Q1 | -0.36 / 53.25 | 7.91 / 53.25 |
Notes: BVPS agrees exactly except NABIL Q2 (254.12 vs 235.64 — restated filing or
share-count timing; newest `submitted_date` wins per SCHEMA). EPS differs by
construction: nepsealpha = true TTM, yonepse/merolagani = annualized run-rate
(profit÷capital×4/q); don't alarm on it. NA `financialsEPS.value` (NABIL 24.66)
matches neither — reported-quarter EPS, store as `eps`. NA zeroes negative ROE.

## Cross-check B: last 5 FY dividends, NABIL (bonus+ cash = total)

- Merolagani panel (single %, FY labeled): 082-083 10.80 / 081-082 12.50 / 080-081
  10.00 / 079-080 11.00+0.00 (dup) / 078-079 11.50+0.00 (dup).
- yonepse (split, FY labeled): 2081/2082 1.5+2.0=3.5 / 2080/2081 0+5.25 / 2079/2080
  0+5.263 / 2078/2079 5.0+0.263 / 2077/2078 8.0+0.421.
- Disagreements: FY bases differ (announcement-year vs earning-year labeling — map by
  `announce`/`bookclose` dates, not FY string); ML % matches neither cash nor total
  consistently (081-082: 12.50 vs 3.5); yonepse missing latest 082-083 10.8% cash.
  UPPER: no rows in either source (consistent, non-payer).
- **Superseded 2026-09-24** (the id-join bug): with the index join, yonepse NABIL has
  16 dividend rows incl. bonus 33.5% (bc 2020-12-30), 33.6% (bc 2021-12-31), 18.5%
  (bc 2023-01-02), 12% (bc 2019-12-24) and the latest 5+10.8 — and every nepsetrading
  adjustment step (×1.120 / ×1.335 / ×1.336 / ×1.185) lines up with those book closes.
- Rule: ML panels → `total_pct` with `seq` for dup FYs; cash/bonus split only from
  yonepse or ML announcements; cross-check totals cash+bonus≈total ±0.01.

## Scraper plan (request counts @ ≥1.5 s gap, single worker)

- Full backfill (~350 symbols): merolagani 3/symbol (GET + DividendTab + QuarterlyTab
  POSTs; AnnouncementTab only if split missing) ≈ 1050; nepsealpha 1/symbol ≈ 350;
  yonepse 3 files total. ≈ 1400 reqs ≈ 40 min single-thread, ~10 min with 4 workers.
  Prior session + this session used ~30 requests; budget intact.
- Daily/weekly update: yonepse 3 files (diff on `documents.submitted_date`) +
  nepsealpha only for symbols with new filings (typically <20) + merolagani DividendTab
  for those symbols. ≈ 50 reqs ≈ 2–3 min. Weekly full nepsealpha re-pull ≈ 350 reqs ≈ 9 min.
- Order: yonepse (seed 4–5 y history) → nepsealpha (ratios/TTM) → merolagani
  (deep dividend tail + snapshot); conflict rule per SCHEMA §6.

## Risks

- Merolagani: `__VIEWSTATE`/`__EVENTVALIDATION` must be echoed per symbol-session;
  `QuaterlyTab` typo is literal; bonus/right panels often empty HTML — missing ≠ zero.
  No per-quarter figures on this route at all.
- NepseAlpha: Cloudflare in front (no block seen, but can 403 without browser UA);
  Inertia `data-page` shape may rename (`quartesGrowths` typo is load-bearing);
  only 8 quarters — older history solely from yonepse/merolagani.
- yonepse: unofficial mirror of NEPSE filings (dup rows, one bad-profit row seen,
  dividend file lags a week); `profiles.json` has 647 rows vs 307 financials (delisted
  included — filter `status='A'`). Sector gaps: bank NPL/CAR/CD nowhere (PDF phase).
