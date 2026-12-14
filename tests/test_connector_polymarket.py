"""Unit tests for the Polymarket REST connector."""

from __future__ import annotations

from datetime import UTC, datetime

import httpx

from pm_platform.connectors.polymarket import (
    fetch_polymarket_books_batch,
    fetch_polymarket_quote,
    parse_polymarket_book,
    parse_polymarket_volume_24h,
)

SAMPLE_CLOB_BOOK = {
    "market": "0x0f49db97f71c68b1e42a6d16e3de93d85dbf7d4148e3f018eb79e88554be9f75",
    "asset_id": "54533043819946592547517511176940999955633860128497669742211153063842200957669",
    "timestamp": "1796416504433",
    "bids": [
        {"price": "0.083", "size": "200"},
        {"price": "0.086", "size": "100"},
        {"price": "0.087", "size": "1352.95"},
    ],
    "asks": [
        {"price": "0.096", "size": "1474.03"},
        {"price": "0.093", "size": "154"},
        {"price": "0.088", "size": "1200.25"},
    ],
    "tick_size": "0.001",
}

SAMPLE_GAMMA_MARKET = {
    "conditionId": "0x0f49db97f71c68b1e42a6d16e3de93d85dbf7d4148e3f018eb79e88554be9f75",
    "volume24hr": 59671.941294,
}


def test_parse_polymarket_book_extracts_top_of_book() -> None:
    """Verify best bid/ask, mid price, spread, and UTC timestamp parsing."""
    # Arrange
    volume_24h = parse_polymarket_volume_24h(SAMPLE_GAMMA_MARKET)

    # Act
    quote = parse_polymarket_book(SAMPLE_CLOB_BOOK, volume_24h=volume_24h)

    # Assert
    assert quote.condition_id == SAMPLE_CLOB_BOOK["market"]
    assert quote.token_id == SAMPLE_CLOB_BOOK["asset_id"]
    assert quote.best_bid == 0.087
    assert quote.best_ask == 0.088
    assert quote.mid_price == 0.0875
    assert quote.spread == 0.001
    assert quote.volume_24h == 59671.941294
    assert quote.ts_utc == datetime.fromtimestamp(1796416504433 / 1000.0, tz=UTC)


def test_parse_polymarket_book_handles_empty_orderbook() -> None:
    """Verify empty bids/asks produce None quote prices without raising."""
    # Arrange
    empty_book = {
        "market": "0xabc",
        "asset_id": "123",
        "timestamp": "1796416504433",
        "bids": [],
        "asks": [],
    }

    # Act
    quote = parse_polymarket_book(empty_book)

    # Assert
    assert quote.best_bid is None
    assert quote.best_ask is None
    assert quote.mid_price is None
    assert quote.spread is None


async def test_fetch_polymarket_quote_retries_on_429() -> None:
    """Verify HTTP 429 triggers retry and succeeds on subsequent response."""
    # Arrange
    attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        if request.url.host == "clob.polymarket.com":
            attempts += 1
            if attempts == 1:
                return httpx.Response(429, headers={"Retry-After": "0"})
            return httpx.Response(200, json=SAMPLE_CLOB_BOOK)
        if request.url.host == "gamma-api.polymarket.com":
            return httpx.Response(200, json=[SAMPLE_GAMMA_MARKET])
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)

    # Act
    async with httpx.AsyncClient(transport=transport) as client:
        quote = await fetch_polymarket_quote(
            client,
            str(SAMPLE_CLOB_BOOK["asset_id"]),
            condition_id=str(SAMPLE_CLOB_BOOK["market"]),
            base_delay_sec=0.0,
        )

    # Assert
    assert attempts == 2
    assert quote.mid_price == 0.0875
    assert quote.volume_24h == 59671.941294


async def test_fetch_polymarket_books_batch() -> None:
    """Verify batch POST /books parsing with optional volume lookup."""

    # Arrange
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/books":
            return httpx.Response(200, json=[SAMPLE_CLOB_BOOK])
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    cond_id = str(SAMPLE_CLOB_BOOK["market"])

    # Act
    async with httpx.AsyncClient(transport=transport) as client:
        quotes = await fetch_polymarket_books_batch(
            client,
            [str(SAMPLE_CLOB_BOOK["asset_id"])],
            volumes_by_condition={cond_id: 59671.94},
            base_delay_sec=0.0,
        )

    # Assert
    assert len(quotes) == 1
    assert quotes[0].best_bid == 0.087
    assert quotes[0].volume_24h == 59671.94
