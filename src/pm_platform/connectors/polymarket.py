"""Pure async REST connector for Polymarket CLOB and Gamma APIs."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
import logging
from typing import Any

import httpx

from pm_platform.connectors.http_retry import request_with_retry

logger = logging.getLogger(__name__)

POLYMARKET_CLOB_BASE_URL = "https://clob.polymarket.com"
POLYMARKET_GAMMA_BASE_URL = "https://gamma-api.polymarket.com"


@dataclass(frozen=True)
class PolymarketQuote:
    """Normalized top-of-book quote snapshot from Polymarket."""

    condition_id: str
    token_id: str
    best_bid: float | None
    best_ask: float | None
    mid_price: float | None
    spread: float | None
    volume_24h: float | None
    ts_utc: datetime


def _extract_best_bid(levels: list[dict[str, Any]]) -> float | None:
    """Find highest bid price in CLOB orderbook levels."""
    # CLOB often returns bids sorted ascending; best bid is the maximum
    best: float | None = None
    for level in levels:
        price = float(level["price"])
        if best is None or price > best:
            best = price
    return best


def _extract_best_ask(levels: list[dict[str, Any]]) -> float | None:
    """Find lowest ask price in CLOB orderbook levels."""
    # CLOB often returns asks sorted descending; best ask is the minimum
    best: float | None = None
    for level in levels:
        price = float(level["price"])
        if best is None or price < best:
            best = price
    return best


def parse_polymarket_volume_24h(gamma_market_payload: dict[str, Any]) -> float | None:
    """Extract 24h USD volume from a Polymarket Gamma market payload."""
    raw_volume = gamma_market_payload.get("volume24hr")
    if raw_volume is None:
        raw_volume = gamma_market_payload.get("volume24hrClob")
    if raw_volume is None:
        return None
    return float(raw_volume)


def parse_polymarket_book(
    book_payload: dict[str, Any],
    *,
    volume_24h: float | None = None,
) -> PolymarketQuote:
    """Parse a Polymarket CLOB /book payload into a normalized PolymarketQuote."""
    bids = book_payload.get("bids", [])
    asks = book_payload.get("asks", [])

    best_bid = _extract_best_bid(bids)
    best_ask = _extract_best_ask(asks)

    if best_bid is not None and best_ask is not None:
        mid_price = round((best_bid + best_ask) / 2.0, 6)
        spread = round(best_ask - best_bid, 6)
    else:
        mid_price = None
        spread = None

    # Polymarket CLOB returns timestamp as a millisecond Unix epoch string
    raw_ts = book_payload.get("timestamp")
    if raw_ts is not None:
        ts_utc = datetime.fromtimestamp(int(raw_ts) / 1000.0, tz=UTC)
    else:
        ts_utc = datetime.now(tz=UTC)

    return PolymarketQuote(
        condition_id=str(book_payload.get("market", "")),
        token_id=str(book_payload.get("asset_id", "")),
        best_bid=best_bid,
        best_ask=best_ask,
        mid_price=mid_price,
        spread=spread,
        volume_24h=volume_24h,
        ts_utc=ts_utc,
    )


async def fetch_polymarket_quote(
    client: httpx.AsyncClient,
    token_id: str,
    *,
    condition_id: str | None = None,
    max_retries: int = 3,
    base_delay_sec: float = 0.5,
) -> PolymarketQuote:
    """Fetch top-of-book quote (and optional 24h volume) for a Polymarket CLOB token."""
    book_url = f"{POLYMARKET_CLOB_BASE_URL}/book"
    book_response = await request_with_retry(
        client,
        "GET",
        book_url,
        params={"token_id": token_id},
        max_retries=max_retries,
        base_delay_sec=base_delay_sec,
    )
    book_payload = book_response.json()

    volume_24h: float | None = None
    if condition_id is not None:
        gamma_url = f"{POLYMARKET_GAMMA_BASE_URL}/markets"
        gamma_response = await request_with_retry(
            client,
            "GET",
            gamma_url,
            params={"condition_ids": condition_id},
            max_retries=max_retries,
            base_delay_sec=base_delay_sec,
        )
        gamma_markets = gamma_response.json()
        if isinstance(gamma_markets, list) and gamma_markets:
            volume_24h = parse_polymarket_volume_24h(gamma_markets[0])

    return parse_polymarket_book(book_payload, volume_24h=volume_24h)


async def fetch_polymarket_books_batch(
    client: httpx.AsyncClient,
    token_ids: list[str],
    *,
    volumes_by_condition: dict[str, float] | None = None,
    max_retries: int = 3,
    base_delay_sec: float = 0.5,
) -> list[PolymarketQuote]:
    """Fetch top-of-book snapshots for multiple Polymarket tokens in one batch request."""
    if not token_ids:
        return []

    payload_body = [{"token_id": token_id} for token_id in token_ids]
    books_url = f"{POLYMARKET_CLOB_BASE_URL}/books"
    response = await request_with_retry(
        client,
        "POST",
        books_url,
        json_body=payload_body,
        max_retries=max_retries,
        base_delay_sec=base_delay_sec,
    )
    raw_books = response.json()

    quotes: list[PolymarketQuote] = []
    for book_payload in raw_books:
        condition_id = str(book_payload.get("market", ""))
        volume_24h = (
            volumes_by_condition.get(condition_id) if volumes_by_condition is not None else None
        )
        quotes.append(parse_polymarket_book(book_payload, volume_24h=volume_24h))
    return quotes
