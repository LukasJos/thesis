"""Shared async HTTP retry helper with exponential backoff and jitter."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
import logging
import random
from typing import Any

import httpx

logger = logging.getLogger(__name__)

RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


def _compute_retry_delay(
    attempt: int,
    base_delay_sec: float,
    response: httpx.Response | None,
) -> float:
    """Compute wait duration honoring numeric or HTTP-date Retry-After when available."""
    if response is not None:
        retry_after_raw = response.headers.get("Retry-After")
        if retry_after_raw is not None:
            stripped_value = retry_after_raw.strip()
            try:
                retry_after_val = float(stripped_value)
                if retry_after_val >= 0.0:
                    return retry_after_val
            except ValueError:
                # If the header is not numeric, parse it as an RFC 7231 HTTP-date
                try:
                    retry_dt = parsedate_to_datetime(stripped_value)
                except (TypeError, ValueError, IndexError):
                    retry_dt = None

                if retry_dt is not None:
                    if retry_dt.tzinfo is None:
                        retry_dt = retry_dt.replace(tzinfo=UTC)
                    delta_sec = (retry_dt - datetime.now(tz=UTC)).total_seconds()
                    return max(0.0, delta_sec)

            logger.warning("Ignoring unparseable Retry-After header value: %r", retry_after_raw)

    # Exponential backoff with random jitter to prevent synchronized retries
    exponential_delay = base_delay_sec * (2**attempt)
    jitter = random.uniform(0.0, base_delay_sec * 0.5)
    return exponential_delay + jitter


async def request_with_retry(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    *,
    params: dict[str, Any] | None = None,
    json_body: Any = None,
    max_retries: int = 3,
    base_delay_sec: float = 0.5,
    timeout_sec: float = 15.0,
) -> httpx.Response:
    """Execute an async HTTP request with retries on transient errors and rate limits."""
    last_error: Exception | None = None

    for attempt in range(max_retries + 1):
        try:
            response = await client.request(
                method=method,
                url=url,
                params=params,
                json=json_body,
                timeout=timeout_sec,
            )
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            last_error = exc
            if attempt >= max_retries:
                logger.error(
                    "HTTP %s %s failed after %d retries: %s", method, url, max_retries, exc
                )
                raise
            delay_sec = _compute_retry_delay(attempt, base_delay_sec, None)
            logger.warning(
                "HTTP %s %s transport error (%s), retrying in %.2fs (attempt %d/%d)",
                method,
                url,
                type(exc).__name__,
                delay_sec,
                attempt + 1,
                max_retries,
            )
            await asyncio.sleep(delay_sec)
            continue

        if response.status_code in RETRYABLE_STATUS_CODES:
            if attempt >= max_retries:
                logger.error(
                    "HTTP %s %s returned %d after %d retries",
                    method,
                    url,
                    response.status_code,
                    max_retries,
                )
                response.raise_for_status()
            delay_sec = _compute_retry_delay(attempt, base_delay_sec, response)
            logger.warning(
                "HTTP %s %s returned %d, retrying in %.2fs (attempt %d/%d)",
                method,
                url,
                response.status_code,
                delay_sec,
                attempt + 1,
                max_retries,
            )
            await asyncio.sleep(delay_sec)
            continue

        response.raise_for_status()
        return response

    if last_error is not None:
        raise last_error
    raise RuntimeError(f"Unexpected retry loop exit for {method} {url}")
