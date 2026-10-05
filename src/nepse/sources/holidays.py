"""nepse_holidays: NEPSE market holidays from nepalstock and sharehub (STEP6G).

Table ``data/clean/nepse_holidays/data.parquet``, PK ``(source, holiday_date)``.
Both sources' rows are kept; each fetch atomically replaces that source+year.

- nepalstock (official, 2010+): ``GET /api/nots/holiday/list?year=YYYY`` with a
  ``Salter`` token. The token comes from ``/api/authenticate/prove`` and is
  cleaned by the site's own ``css.wasm`` (cached in ``data/raw/nepalstock/``;
  needs ``wasmtime``). The token is kept in memory only. TLS verification is
  off for nepalstock only (its chain is broken) and a browser User-Agent is
  required.
- sharehub (2025+): ``GET /data/api/v1/holiday?year=YYYY&page=N``, page size
  10, follow ``totalItems``. ``isActive=false`` rows are skipped (counted).

At most 1 request per second per site.

    uv run nepse holidays --years 2010-2027 [--source nepalstock|sharehub|all]
"""
from __future__ import annotations

import datetime as dt
import time
from pathlib import Path

import httpx
import polars as pl

from nepse import config, storage

TABLE_DIRNAME = "nepse_holidays"
PK = ["source", "holiday_date"]
SOURCES = ("nepalstock", "sharehub")
DELAY = 1.0

HOLIDAYS_SCHEMA: dict[str, pl.DataType] = {
    "holiday_date": pl.Date,
    "description": pl.String,
    "source": pl.String,
    "year": pl.Int32,
    "fetched_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}

NS_BASE = "https://www.nepalstock.com"
SH_URL = "https://sharehubnepal.com/data/api/v1/holiday"
_UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/153.0.0.0 Safari/537.36")


def table_path() -> Path:
    return Path(config.CLEAN_DIR) / TABLE_DIRNAME / "data.parquet"


def _empty() -> pl.DataFrame:
    return pl.DataFrame(schema=HOLIDAYS_SCHEMA)


def read_table() -> pl.DataFrame:
    path = table_path()
    if not path.exists():
        return _empty()
    return pl.read_parquet(path)


def _rows(source: str, year: int, items: list[tuple[str, str]],
          now: dt.datetime) -> pl.DataFrame:
    seen: dict[dt.date, str] = {}
    for date_s, desc in items:
        d = dt.date.fromisoformat(date_s[:10])
        seen.setdefault(d, (desc or "").strip())
    return pl.DataFrame(
        {
            "holiday_date": list(seen),
            "description": list(seen.values()),
            "source": [source] * len(seen),
            "year": [year] * len(seen),
            "fetched_at": [now] * len(seen),
        },
        schema=HOLIDAYS_SCHEMA,
    ).sort("holiday_date")


def replace_source_year(source: str, year: int, new: pl.DataFrame) -> None:
    """Atomically swap one source+year's rows in the table."""
    old = read_table()
    keep = old.filter(~((pl.col("source") == source) & (pl.col("year") == year)))
    out = pl.concat([keep, new.select(list(HOLIDAYS_SCHEMA))]).sort(PK)
    storage._atomic_write(out, table_path())


# --- nepalstock ---------------------------------------------------------

class NepalstockClient:
    """Minimal authenticated client (token cleaned with the site's wasm)."""

    def __init__(self, delay: float = DELAY, http: httpx.Client | None = None) -> None:
        self.delay = delay
        self._http = http or httpx.Client(
            base_url=NS_BASE, headers={"User-Agent": _UA}, verify=False, timeout=30.0)
        self._last = 0.0
        self._token: str | None = None
        self._instance = None

    def _wait(self) -> None:
        gap = self.delay - (time.monotonic() - self._last)
        if gap > 0:
            time.sleep(gap)
        self._last = time.monotonic()

    def _wasm(self):  # noqa: ANN202
        if self._instance is None:
            import wasmtime  # local: only needed for nepalstock

            path = Path(config.RAW_DIR) / "nepalstock" / "css.wasm"
            if not path.exists():
                self._wait()
                r = self._http.get("/assets/prod/css.wasm")
                r.raise_for_status()
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(r.content)
            engine = wasmtime.Engine()
            store = wasmtime.Store(engine)
            module = wasmtime.Module.from_file(engine, str(path))
            self._instance = (store, wasmtime.Instance(store, module, []))
        return self._instance

    @staticmethod
    def _strip(token: str, positions: list[int]) -> str:
        for pos in sorted(positions, reverse=True):
            token = token[:pos] + token[pos + 1:]
        return token

    def _fetch_token(self) -> str:
        self._wait()
        r = self._http.get("/api/authenticate/prove")
        r.raise_for_status()
        d = r.json()
        store, inst = self._wasm()
        ex = inst.exports(store)

        def call(name: str, *a: int) -> int:
            return ex[name](store, *a)

        s1, s2, s3, s4, s5 = (d[f"salt{i}"] for i in range(1, 6))
        return self._strip(d["accessToken"], [
            call("cdx", s1, s2, s3, s4, s5),
            call("rdx", s1, s2, s4, s3, s5),
            call("bdx", s1, s2, s4, s3, s5),
            call("ndx", s1, s2, s4, s3, s5),
            call("mdx", s1, s2, s4, s3, s5),
        ])

    def get_json(self, path: str, params: dict | None = None) -> object:
        for attempt in range(2):
            if self._token is None:
                self._token = self._fetch_token()
            self._wait()
            r = self._http.get(path, params=params,
                               headers={"Authorization": f"Salter {self._token}"})
            if r.status_code == 401 and attempt == 0:
                self._token = None
                continue
            r.raise_for_status()
            return r.json()
        raise RuntimeError("unreachable")  # pragma: no cover

    def close(self) -> None:
        self._http.close()


def parse_nepalstock(payload: object, year: int, now: dt.datetime) -> pl.DataFrame:
    if not isinstance(payload, list):
        raise ValueError(f"nepalstock holiday payload is not a list: {type(payload)}")
    items = [(p["holidayDate"], p.get("holidayDescription") or "") for p in payload]
    return _rows("nepalstock", year, items, now)


def fetch_nepalstock(client: NepalstockClient, year: int,
                     now: dt.datetime | None = None) -> pl.DataFrame:
    now = now or dt.datetime.now(dt.UTC)
    payload = client.get_json("/api/nots/holiday/list", {"year": str(year)})
    return parse_nepalstock(payload, year, now)


# --- sharehub -----------------------------------------------------------

def fetch_sharehub(http: httpx.Client, year: int, now: dt.datetime | None = None,
                   delay: float = DELAY) -> tuple[pl.DataFrame, int]:
    """Return (rows, number of inactive rows skipped)."""
    now = now or dt.datetime.now(dt.UTC)
    items: list[tuple[str, str]] = []
    inactive = 0
    page = 1
    while True:
        r = http.get(SH_URL, params={"year": str(year), "page": str(page)},
                     headers={"User-Agent": _UA}, timeout=30.0)
        r.raise_for_status()
        data = r.json()["data"]
        content = data.get("content") or []
        for c in content:
            if c.get("isActive") is False:
                inactive += 1
                continue
            items.append((c["date"], c.get("description") or ""))
        total = int(data.get("totalItems") or 0)
        if not content or page * int(data.get("pageSize") or 10) >= total:
            break
        page += 1
        time.sleep(delay)
    return _rows("sharehub", year, items, now), inactive


# --- driver -------------------------------------------------------------

def run(years: list[int], sources: list[str]) -> dict[str, dict]:
    """Fetch and store. Returns per-source ``{ok, failed, rows, inactive, errors}``."""
    stats: dict[str, dict] = {}
    for source in sources:
        st = {"ok": 0, "failed": 0, "rows": {}, "inactive": 0, "errors": []}
        stats[source] = st
        client = NepalstockClient() if source == "nepalstock" else None
        http = httpx.Client() if source == "sharehub" else None
        try:
            for i, year in enumerate(years):
                try:
                    if client is not None:
                        df = fetch_nepalstock(client, year)
                    else:
                        if i:
                            time.sleep(DELAY)
                        df, skipped = fetch_sharehub(http, year)
                        st["inactive"] += skipped
                    replace_source_year(source, year, df)
                    st["ok"] += 1
                    st["rows"][year] = df.height
                except Exception as exc:  # one bad year/source must not stop the rest
                    st["failed"] += 1
                    st["errors"].append(f"{year}: {type(exc).__name__}: {exc}")
        finally:
            if client is not None:
                client.close()
            if http is not None:
                http.close()
    return stats
