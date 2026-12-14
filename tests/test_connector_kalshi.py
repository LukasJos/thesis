"""Unit tests for the Kalshi Trade API v2 REST connector."""

from __future__ import annotations

from datetime import UTC, datetime

import httpx

from pm_platform.connectors.kalshi import (
    fetch_kalshi_quote,
    fetch_kalshi_quotes_batch,
    normalize_kalshi_price,
    parse_kalshi_market,
    parse_kalshi_orderbook_top,
)

SAMPLE_KALSHI_MARKET = {
    "market": {
        "event_ticker": "KXELONMARS-99",
        "ticker": "KXELONMARS-99",
        "status": "active",
        "yes_bid_dollars": "0.1000",
        "yes_ask_dollars": "0.1200",
        "volume_24h_fp": "104.45",
        "open_interest_fp": "39849.84",
    }
}

SAMPLE_KALSHI_ORDERBOOK = {
    "orderbook_fp": {
        "no_dollars": [
            ["0.8600", "132.93"],
            ["0.8700", "1457.78"],
            ["0.8800", "37.31"],
        ],
        "yes_dollars": [
            ["0.0800", "1473.40"],
            ["0.0900", "1563.73"],
            ["0.1000", "1057.02"],
        ],
    }
}


def test_parse_kalshi_market_normalizes_dollars_and_fp() -> None:
    """Verify Kalshi market payload parsing into normalized KalshiQuote."""
    # Arrange
    fixed_ts = datetime(2026, 12, 4, 21, 0, tzinfo=UTC)

    # Act
    quote = parse_kalshi_market(SAMPLE_KALSHI_MARKET, fetched_at_utc=fixed_ts)

    # Assert
    assert quote.market_ticker == "KXELONMARS-99"
    assert quote.event_ticker == "KXELONMARS-99"
    assert quote.best_bid == 0.10
    assert quote.best_ask == 0.12
    assert quote.mid_price == 0.11
    assert quote.spread == 0.02
    assert quote.volume_24h == 104.45
    assert quote.open_interest == 39849.84
    assert quote.ts_utc == fixed_ts


def test_parse_kalshi_orderbook_top_computes_implied_ask() -> None:
    """Verify implied YES ask is derived as 1.0 - best NO bid."""
    # Arrange
    payload = SAMPLE_KALSHI_ORDERBOOK

    # Act
    best_yes_bid, implied_yes_ask = parse_kalshi_orderbook_top(payload)

    # Assert
    assert best_yes_bid == 0.10
    assert implied_yes_ask == 0.12


def test_normalize_kalshi_price_cents() -> None:
    """Verify integer cents normalize to [0.0, 1.0] probability."""
    # Arrange & Act
    prob = normalize_kalshi_price(55, is_cents=True)

    # Assert
    assert prob == 0.55


async def test_fetch_kalshi_quote_and_batch() -> None:
    """Verify single and batch Kalshi fetchers via MockTransport."""

    # Arrange
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/trade-api/v2/markets/KXELONMARS-99":
            return httpx.Response(200, json=SAMPLE_KALSHI_MARKET)
        if request.url.path == "/trade-api/v2/markets":
            return httpx.Response(200, json={"markets": [SAMPLE_KALSHI_MARKET["market"]]})
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)

    # Act
    async with httpx.AsyncClient(transport=transport) as client:
        single_quote = await fetch_kalshi_quote(client, "KXELONMARS-99", base_delay_sec=0.0)
        batch_quotes = await fetch_kalshi_quotes_batch(
            client, ["KXELONMARS-99"], base_delay_sec=0.0
        )

    # Assert
    assert single_quote.mid_price == 0.11
    assert len(batch_quotes) == 1
    assert batch_quotes[0].best_ask == 0.12
