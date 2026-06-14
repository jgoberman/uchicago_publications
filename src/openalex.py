from __future__ import annotations

import logging
import time
from typing import Iterator

import httpx

from .config import OpenAlexConfig


BASE_URL = "https://api.openalex.org"
log = logging.getLogger("uchicago_publications")


class PlanUpgradeRequired(RuntimeError):
    """Raised when OpenAlex rejects a request because a filter requires a paid plan."""


class OpenAlexClient:
    def __init__(self, mailto: str, cfg: OpenAlexConfig):
        self.mailto = mailto
        self.cfg = cfg
        self.client = httpx.Client(
            timeout=cfg.timeout_seconds,
            headers={
                "User-Agent": f"uchicago-publications-tracker/0.1 ({mailto})",
                "Accept": "application/json",
            },
        )
        self._last_request_at = 0.0

    def close(self) -> None:
        self.client.close()

    def __enter__(self) -> "OpenAlexClient":
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    # -------------------------------------------------------------------

    def _throttle(self) -> None:
        elapsed = time.monotonic() - self._last_request_at
        gap = self.cfg.min_request_interval_seconds
        if elapsed < gap:
            time.sleep(gap - elapsed)
        self._last_request_at = time.monotonic()

    def _get(self, path: str, params: dict) -> dict:
        params = {**params, "mailto": self.mailto}
        last_error: Exception | None = None
        for attempt in range(self.cfg.max_retries):
            self._throttle()
            try:
                r = self.client.get(f"{BASE_URL}{path}", params=params)
            except httpx.RequestError as e:
                last_error = e
                wait = 2 ** attempt
                log.warning(
                    "openalex request error (%s); retry %d/%d in %ds",
                    e, attempt + 1, self.cfg.max_retries, wait,
                )
                time.sleep(wait)
                continue

            if r.status_code == 429 or r.status_code >= 500:
                # OpenAlex returns 429 *both* for true rate-limiting and for
                # "this filter requires a paid plan". The latter is permanent
                # and must not be retried.
                body_lower = r.text.lower() if r.text else ""
                if r.status_code == 429 and "plan upgrade required" in body_lower:
                    raise PlanUpgradeRequired(r.text.strip() or "plan upgrade required")
                wait = 2 ** attempt
                log.warning(
                    "openalex status %d; retry %d/%d in %ds",
                    r.status_code, attempt + 1, self.cfg.max_retries, wait,
                )
                time.sleep(wait)
                continue

            r.raise_for_status()
            return r.json()

        raise RuntimeError(
            f"openalex: max retries ({self.cfg.max_retries}) exceeded for {path}"
        ) from last_error

    # -------------------------------------------------------------------

    def iter_works(
        self,
        institution_id: str,
        from_publication_date: str,
        from_updated_date: str | None = None,
    ) -> Iterator[dict]:
        """Yields OpenAlex work payloads matching the filters.

        Uses cursor pagination, which is required for result sets >10k.
        """
        filter_parts = [
            f"authorships.institutions.lineage:{institution_id}",
            f"from_publication_date:{from_publication_date}",
        ]
        if from_updated_date:
            filter_parts.append(f"from_updated_date:{from_updated_date}")

        params = {
            "filter": ",".join(filter_parts),
            "per-page": self.cfg.per_page,
            "cursor": "*",
        }

        page = 0
        while True:
            page += 1
            data = self._get("/works", params)
            results = data.get("results", [])
            log.debug("openalex page %d: %d results", page, len(results))
            for work in results:
                yield work

            next_cursor = data.get("meta", {}).get("next_cursor")
            if not next_cursor or not results:
                return
            params["cursor"] = next_cursor
