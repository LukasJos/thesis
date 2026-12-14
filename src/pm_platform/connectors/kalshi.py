"""Pure async REST connector for Kalshi Trade API v2 public endpoints."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
import logging
from typing import Any

import httpx

from pm_platform.connectors.http_retry import request_with_retry

logger = logging.getLogger(__name__)

KALSHI_BASE_URL = "https://api.elections.kalshi.com/trade-api/v2"


@dataclass(frozen=True)
class KalshiQuote:
    """Normalized top-of-book quote snapshot from Kalshi Trade API v2."""

    market_ticker: str
    event_ticker: str
    best_bid: float | None
    best_ask: float | None
    mid_price: float | None
    spread: float | None
    volume_24h: float | None
    open_interest: float | None
    ts_utc: datetime


def normalize_kalshi_price(
    raw_value: str | float | int | None,
    *,
    is_cents: bool = False,
) -> float | None:
    """Normalize Kalshi price strings or integer cents into probability [0.0, 1.0]."""
    if raw_value is None or raw_value == "":
        return None
    numeric_value = float(raw_value)
    if is_cents:
        # Legacy Kalshi format returned integer cents (0-100) instead of dollar strings
        numeric_value = numeric_value / 100.0
    if numeric_value < 0.0 or numeric_value > 1.0:
        raise ValueError(f"Kalshi probability out of range [0.0, 1.0]: {numeric_value}")
    return round(numeric_value, 6)


def _parse_optional_float(raw_value: str | float | int | None) -> float | None:
    """Parse optional numeric or fixed-point string field to float."""
    if raw_value is None or raw_value == "":
        return None
    return float(raw_value)


def parse_kalshi_market(
    payload: dict[str, Any],
    *,
    fetched_at_utc: datetime | None = None,
) -> KalshiQuote:
    """Parse a Kalshi /markets/{ticker} or /markets item into a normalized KalshiQuote."""
    # /markets/{ticker} wraps data under 'market', while list responses return objects directly
    market = payload.get("market", payload)

    best_bid = normalize_kalshi_price(market.get("yes_bid_dollars"))
    if best_bid is None and market.get("yes_bid") is not None:
        best_bid = normalize_kalshi_price(market.get("yes_bid"), is_cents=True)

    best_ask = normalize_kalshi_price(market.get("yes_ask_dollars"))
    if best_ask is None and market.get("yes_ask") is not None:
        best_ask = normalize_kalshi_price(market.get("yes_ask"), is_cents=True)

    if best_bid is not None and best_ask is not None:
        mid_price = round((best_bid + best_ask) / 2.0, 6)
        spread = round(best_ask - best_bid, 6)
    else:
        mid_price = None
        spread = None

    volume_24h = _parse_optional_float(market.get("volume_24h_fp"))
    if volume_24h is None:
        volume_24h = _parse_optional_float(market.get("volume_24h"))

    open_interest = _parse_optional_float(market.get("open_interest_fp"))
    if open_interest is None:
        open_interest = _parse_optional_float(market.get("open_interest"))

    ts_utc = fetched_at_utc if fetched_at_utc is not None else datetime.now(tz=UTC)

    return KalshiQuote(
        market_ticker=str(market.get("ticker", "")),
        event_ticker=str(market.get("event_ticker", "")),
        best_bid=best_bid,
        best_ask=best_ask,
        mid_price=mid_price,
        spread=spread,
        volume_24h=volume_24h,
        open_interest=open_interest,
        ts_utc=ts_utc,
    )


def parse_kalshi_orderbook_top(payload: dict[str, Any]) -> tuple[float | None, float | None]:
    """Extract (best_yes_bid, implied_best_yes_ask) from Kalshi orderbook_fp payload."""
    orderbook = payload.get("orderbook_fp", {})
    yes_bids = orderbook.get("yes_dollars", [])
    no_bids = orderbook.get("no_dollars", [])

    # Kalshi orders price levels ascending; best bid is the maximum
    best_yes_bid: float | None = None
    for level in yes_bids:
        price = normalize_kalshi_price(level[0])
        if price is not None and (best_yes_bid is None or price > best_yes_bid):
            best_yes_bid = price

    # Kalshi orderbook only lists YES and NO bids; implied YES ask = 1.0 - best NO bid
    best_no_bid: float | None = None
    for level in no_bids:
        price = normalize_kalshi_price(level[0])
        if price is not None and (best_no_bid is None or price > best_no_bid):
            best_no_bid = price

    implied_yes_ask = round(1.0 - best_no_bid, 6) if best_no_bid is not None else None
    return best_yes_bid, implied_yes_ask


async def fetch_kalshi_quote(
    client: httpx.AsyncClient,
    market_ticker: str,
    *,
    max_retries: int = 3,
    base_delay_sec: float = 0.5,
) -> KalshiQuote:
    """Fetch and normalize current top-of-book quote for a single Kalshi market."""
    url = f"{KALSHI_BASE_URL}/markets/{market_ticker}"
    response = await request_with_retry(
        client,
        "GET",
        url,
        max_retries=max_retries,
        base_delay_sec=base_delay_sec,
    )
    return parse_kalshi_market(response.json())


async def fetch_kalshi_quotes_batch(
    client: httpx.AsyncClient,
    market_tickers: list[str],
    *,
    max_retries: int = 3,
    base_delay_sec: float = 0.5,
) -> list[KalshiQuote]:
    """Fetch and normalize quotes for multiple Kalshi tickers in a single GET request."""
    if not market_tickers:
        return []

    url = f"{KALSHI_BASE_URL}/markets"
    response = await request_with_retry(
        client,
        "GET",
        url,
        params={"tickers": ",".join(market_tickers)},
        max_retries=max_retries,
        base_delay_sec=base_delay_sec,
    )
    markets = response.json().get("markets", [])
    fetched_at = datetime.now(tz=UTC)

    quotes: list[KalshiQuote] = []
    for market_payload in markets:
        quotes.append(parse_kalshi_market(market_payload, fetched_at_utc=fetched_at))
    return quotes
