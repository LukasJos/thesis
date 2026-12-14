"""Deterministic unit tests for the 24/7 async REST collector."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
import logging
from pathlib import Path

import httpx
import polars as pl
from pydantic import SecretStr
import pytest

from pm_platform.collector.poller import (
    KALSHI_BRONZE_SCHEMA,
    POLYMARKET_BRONZE_SCHEMA,
    QuoteBuffer,
    poll_once,
    run_poller,
)
from pm_platform.config import Settings
from pm_platform.config_markets import CanonicalMarket


def _build_synthetic_market(suffix: str = "a") -> CanonicalMarket:
    """Create a minimal valid CanonicalMarket model for unit tests."""
    return CanonicalMarket.model_validate(
        {
            "canonical_id": f"test_market_{suffix}",
            "title": f"Test Market {suffix}",
            "category": "macro",
            "status": "active",
            "resolution": {
                "source": "BLS",
                "criteria": "Test criteria",
                "settlement_tz": "America/New_York",
                "expiry_utc": "2027-12-31T23:59:00Z",
            },
            "venues": {
                "polymarket": {
                    "condition_id": f"0xcond_{suffix}",
                    "clob_token_ids": {
                        "yes": f"token_yes_{suffix}",
                        "no": f"token_no_{suffix}",
                    },
                    "tick_size": 0.01,
                    "fees": {"maker_bps": 0, "taker_bps": 0},
                },
                "kalshi": {
                    "event_ticker": f"KXEVENT-{suffix.upper()}",
                    "market_ticker": f"KXMARKET-{suffix.upper()}",
                    "tick_size": 0.01,
                    "fees": {"maker_bps": 0, "taker_bps": 70, "settlement_bps": 0},
                },
            },
            "reference_series": {
                "fred": {"series_id": "DFEDTARU", "frequency": "daily"},
            },
        }
    )


def _polymarket_book_payload(condition_id: str, token_id: str) -> dict[str, object]:
    """Return a sample Polymarket CLOB /book payload."""
    return {
        "market": condition_id,
        "asset_id": token_id,
        "timestamp": "1796416504433",
        "bids": [{"price": "0.42", "size": "150"}],
        "asks": [{"price": "0.44", "size": "200"}],
    }


def _kalshi_market_payload(market_ticker: str, event_ticker: str) -> dict[str, object]:
    """Return a sample Kalshi /markets/{ticker} payload."""
    return {
        "market": {
            "ticker": market_ticker,
            "event_ticker": event_ticker,
            "yes_bid_dollars": "0.4100",
            "yes_ask_dollars": "0.4500",
            "volume_24h_fp": "1234.50",
            "open_interest_fp": "5678.00",
        }
    }


async def test_poll_once_buffers_polymarket_and_kalshi_quotes() -> None:
    """Verify poll_once fetches both venues in parallel and buffers normalized rows."""
    # Arrange
    market = _build_synthetic_market("a")
    buffer = QuoteBuffer()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "clob.polymarket.com" and request.url.path == "/book":
            return httpx.Response(200, json=_polymarket_book_payload("0xcond_a", "token_yes_a"))
        if request.url.host == "gamma-api.polymarket.com" and request.url.path == "/markets":
            return httpx.Response(200, json=[{"conditionId": "0xcond_a", "volume24hr": 9876.5}])
        if request.url.host == "api.elections.kalshi.com":
            return httpx.Response(200, json=_kalshi_market_payload("KXMARKET-A", "KXEVENT-A"))
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)

    # Act
    async with httpx.AsyncClient(transport=transport) as client:
        succeeded, failed = await poll_once(
            client,
            [market],
            buffer,
            max_retries=0,
            base_delay_sec=0.0,
        )

    # Assert
    assert succeeded == 2
    assert failed == 0
    assert len(buffer.polymarket_rows) == 1
    assert len(buffer.kalshi_rows) == 1

    poly_row = buffer.polymarket_rows[0]
    assert poly_row["canonical_id"] == "test_market_a"
    assert poly_row["mid_price"] == 0.43
    assert poly_row["volume_24h"] == 9876.5
    assert poly_row["ts_utc"].tzinfo == UTC
    assert poly_row["ingested_at_utc"].tzinfo == UTC

    kalshi_row = buffer.kalshi_rows[0]
    assert kalshi_row["canonical_id"] == "test_market_a"
    assert kalshi_row["mid_price"] == 0.43
    assert kalshi_row["open_interest"] == 5678.0
    assert kalshi_row["ts_utc"].tzinfo == UTC
    assert kalshi_row["ingested_at_utc"].tzinfo == UTC


def test_quote_buffer_flush_writes_atomic_bronze_parquet(tmp_path: Path) -> None:
    """Verify flush_to_bronze writes partitioned Parquet with explicit schema and clears buffer."""
    # Arrange
    buffer = QuoteBuffer()
    ingested_at = datetime(2026, 12, 5, 14, 30, 15, tzinfo=UTC)
    quote_ts = datetime(2026, 12, 5, 14, 30, 10, tzinfo=UTC)

    buffer.add_polymarket(
        {
            "ts_utc": quote_ts,
            "ingested_at_utc": ingested_at,
            "canonical_id": "test_market_a",
            "condition_id": "0xcond_a",
            "token_id": "token_yes_a",
            "best_bid": 0.42,
            "best_ask": 0.44,
            "mid_price": 0.43,
            "spread": 0.02,
            "volume_24h": 5000.0,
        }
    )
    buffer.add_kalshi(
        {
            "ts_utc": quote_ts,
            "ingested_at_utc": ingested_at,
            "canonical_id": "test_market_a",
            "market_ticker": "KXMARKET-A",
            "event_ticker": "KXEVENT-A",
            "best_bid": 0.41,
            "best_ask": 0.45,
            "mid_price": 0.43,
            "spread": 0.04,
            "volume_24h": 1200.0,
            "open_interest": 3400.0,
        }
    )

    bronze_dir = tmp_path / "bronze"

    # Act
    written_paths = buffer.flush_to_bronze(bronze_dir, flush_time_utc=ingested_at)

    # Assert
    expected_poly = bronze_dir / "polymarket" / "date=2026-12-05" / "part_143015.parquet"
    expected_kalshi = bronze_dir / "kalshi" / "date=2026-12-05" / "part_143015.parquet"

    assert set(written_paths) == {expected_poly, expected_kalshi}
    assert expected_poly.is_file()
    assert expected_kalshi.is_file()
    assert [p.name for p in expected_poly.parent.iterdir()] == ["part_143015.parquet"]
    assert [p.name for p in expected_kalshi.parent.iterdir()] == ["part_143015.parquet"]
    assert buffer.is_empty()

    poly_df = pl.read_parquet(expected_poly)
    assert dict(poly_df.schema) == POLYMARKET_BRONZE_SCHEMA
    assert poly_df.height == 1

    kalshi_df = pl.read_parquet(expected_kalshi)
    assert dict(kalshi_df.schema) == KALSHI_BRONZE_SCHEMA
    assert kalshi_df.height == 1


def test_quote_buffer_flush_avoids_same_second_overwrite(tmp_path: Path) -> None:
    """Verify two flushes in the same second create distinct part files."""
    # Arrange
    buffer = QuoteBuffer()
    flush_ts = datetime(2026, 12, 5, 14, 30, 15, tzinfo=UTC)
    row = {
        "ts_utc": flush_ts,
        "ingested_at_utc": flush_ts,
        "canonical_id": "test_market_a",
        "condition_id": "0xcond_a",
        "token_id": "token_yes_a",
        "best_bid": 0.5,
        "best_ask": 0.52,
        "mid_price": 0.51,
        "spread": 0.02,
        "volume_24h": 100.0,
    }
    bronze_dir = tmp_path / "bronze"

    # Act
    buffer.add_polymarket(dict(row))
    first_paths = buffer.flush_to_bronze(bronze_dir, flush_time_utc=flush_ts)

    buffer.add_polymarket(dict(row))
    second_paths = buffer.flush_to_bronze(bronze_dir, flush_time_utc=flush_ts)

    # Assert
    assert first_paths == [bronze_dir / "polymarket" / "date=2026-12-05" / "part_143015.parquet"]
    assert second_paths == [bronze_dir / "polymarket" / "date=2026-12-05" / "part_143015_1.parquet"]
    assert first_paths[0].is_file()
    assert second_paths[0].is_file()


async def test_poll_once_continues_when_one_exchange_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify complete outage of one exchange does not stop polling the other."""
    # Arrange
    market = _build_synthetic_market("a")
    buffer = QuoteBuffer()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "clob.polymarket.com":
            return httpx.Response(200, json=_polymarket_book_payload("0xcond_a", "token_yes_a"))
        if request.url.host == "gamma-api.polymarket.com":
            return httpx.Response(200, json=[{"conditionId": "0xcond_a", "volume24hr": 100.0}])
        if request.url.host == "api.elections.kalshi.com":
            return httpx.Response(503, text="Service Unavailable")
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    caplog.set_level(logging.ERROR)

    # Act
    async with httpx.AsyncClient(transport=transport) as client:
        succeeded, failed = await poll_once(
            client,
            [market],
            buffer,
            max_retries=0,
            base_delay_sec=0.0,
        )

    # Assert
    assert succeeded == 1
    assert failed == 1
    assert len(buffer.polymarket_rows) == 1
    assert len(buffer.kalshi_rows) == 0
    assert any("source=kalshi" in rec.message for rec in caplog.records)


async def test_poll_once_continues_when_one_market_fails(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify failure of a single market does not affect remaining markets."""
    # Arrange
    market_a = _build_synthetic_market("a")
    market_b = _build_synthetic_market("b")
    buffer = QuoteBuffer()

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "clob.polymarket.com":
            token_id = request.url.params.get("token_id")
            if token_id == "token_yes_a":
                return httpx.Response(500, text="Internal Server Error")
            return httpx.Response(200, json=_polymarket_book_payload("0xcond_b", "token_yes_b"))
        if request.url.host == "gamma-api.polymarket.com":
            return httpx.Response(200, json=[{"conditionId": "0xcond_b", "volume24hr": 250.0}])
        if request.url.host == "api.elections.kalshi.com":
            if request.url.path.endswith("KXMARKET-A"):
                return httpx.Response(200, json=_kalshi_market_payload("KXMARKET-A", "KXEVENT-A"))
            return httpx.Response(200, json=_kalshi_market_payload("KXMARKET-B", "KXEVENT-B"))
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    caplog.set_level(logging.ERROR)

    # Act
    async with httpx.AsyncClient(transport=transport) as client:
        succeeded, failed = await poll_once(
            client,
            [market_a, market_b],
            buffer,
            max_retries=0,
            base_delay_sec=0.0,
        )

    # Assert
    assert succeeded == 3
    assert failed == 1
    assert len(buffer.polymarket_rows) == 1
    assert buffer.polymarket_rows[0]["canonical_id"] == "test_market_b"
    assert len(buffer.kalshi_rows) == 2
    assert any("canonical_id=test_market_a" in rec.message for rec in caplog.records)


async def test_run_poller_flushes_buffer_on_graceful_shutdown(tmp_path: Path) -> None:
    """Verify run_poller flushes buffered rows on stop_event and updates heartbeat."""
    # Arrange
    market = _build_synthetic_market("a")
    stop_event = asyncio.Event()
    heartbeat_path = tmp_path / "collector_heartbeat"
    settings = Settings(
        app_env="test",
        data_dir=tmp_path / "data",
        config_dir=tmp_path / "config",
        poll_interval_sec=60,
        flush_interval_sec=300,
        collector_heartbeat_path=heartbeat_path,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "clob.polymarket.com":
            return httpx.Response(200, json=_polymarket_book_payload("0xcond_a", "token_yes_a"))
        if request.url.host == "gamma-api.polymarket.com":
            return httpx.Response(200, json=[{"conditionId": "0xcond_a", "volume24hr": 321.0}])
        if request.url.host == "api.elections.kalshi.com":
            # Trigger clean loop shutdown once the first polling cycle completes
            stop_event.set()
            return httpx.Response(200, json=_kalshi_market_payload("KXMARKET-A", "KXEVENT-A"))
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)

    # Act
    async with httpx.AsyncClient(transport=transport) as client:
        await run_poller(
            settings,
            markets=[market],
            client=client,
            stop_event=stop_event,
            install_signal_handlers=False,
            max_retries=0,
            base_delay_sec=0.0,
        )

    # Assert
    assert heartbeat_path.is_file()
    assert heartbeat_path.read_text(encoding="utf-8").strip() != ""

    poly_files = list((settings.bronze_dir / "polymarket").rglob("*.parquet"))
    kalshi_files = list((settings.bronze_dir / "kalshi").rglob("*.parquet"))
    assert len(poly_files) == 1
    assert len(kalshi_files) == 1

    poly_df = pl.read_parquet(poly_files[0])
    kalshi_df = pl.read_parquet(kalshi_files[0])
    assert poly_df.height == 1
    assert kalshi_df.height == 1
    assert poly_df.schema["ts_utc"] == pl.Datetime("ms", "UTC")
    assert kalshi_df.schema["ts_utc"] == pl.Datetime("ms", "UTC")


def test_settings_rejects_default_postgres_password_in_prod() -> None:
    """Verify APP_ENV=prod rejects the default development PostgreSQL password."""
    # Arrange & Act & Assert
    with pytest.raises(ValueError, match="POSTGRES_PASSWORD"):
        Settings(app_env="prod", postgres_password=SecretStr("change_me_local_dev"))

    prod_settings = Settings(
        app_env="prod", postgres_password=SecretStr("strong_prod_password_123")
    )
    assert prod_settings.app_env == "prod"
