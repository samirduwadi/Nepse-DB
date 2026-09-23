"""Polite HTTP client: per-host delay, retries with backoff, clear failures.

Not used by the archive loaders (no scraping in step 0); provided for the
scraper steps. A 403/429 triggers one long backoff, then the error is raised
so the caller can log the day as failed instead of hammering the site.
"""
from __future__ import annotations

import time
from urllib.parse import urlparse

import httpx
from tenacity import (
    retry,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

from nepse import config


class BlockedError(RuntimeError):
    """The host refused us (403/429 even after backing off). Slow down."""


def _is_retryable(exc: BaseException) -> bool:
    if isinstance(exc, BlockedError):
        return False
    if isinstance(exc, httpx.HTTPStatusError) and exc.response is not None:
        return exc.response.status_code >= 500
    return isinstance(exc, httpx.TimeoutException | httpx.NetworkError)


class PoliteClient:
    def __init__(
        self,
        min_delay: float = 1.0,
        timeout: float = 30.0,
        max_attempts: int = 4,
        blocked_backoff: float = 300.0,
    ) -> None:
        self.min_delay = min_delay
        self.timeout = timeout
        self.max_attempts = max_attempts
        self.blocked_backoff = blocked_backoff
        self._last_hit: dict[str, float] = {}
        self._client = httpx.Client(
            timeout=timeout, headers={"User-Agent": config.USER_AGENT}
        )

    def _polite_wait(self, host: str) -> None:
        wait = self.min_delay - (time.monotonic() - self._last_hit.get(host, 0.0))
        if wait > 0:
            time.sleep(wait)
        self._last_hit[host] = time.monotonic()

    def get(self, url: str, **kwargs: object) -> httpx.Response:
        host = urlparse(url).netloc
        self._polite_wait(host)

        @retry(
            retry=retry_if_exception(_is_retryable),
            wait=wait_exponential(multiplier=1, min=2, max=30),
            stop=stop_after_attempt(self.max_attempts),
            reraise=True,
        )
        def _fetch() -> httpx.Response:
            resp = self._client.get(url, **kwargs)  # type: ignore[arg-type]
            if resp.status_code in (403, 429):
                time.sleep(self.blocked_backoff)
                raise BlockedError(f"{resp.status_code} from {host} for {url}")
            resp.raise_for_status()
            return resp

        return _fetch()

    def close(self) -> None:
        self._client.close()
