"""Unit tests for the Dukascopy .bi5 tick connector."""

from __future__ import annotations

from datetime import UTC, datetime
import lzma
import struct

import httpx
import polars as pl

from pm_platform.connectors.dukascopy import (
    DUKASCOPY_SCHEMA,
    DUKASCOPY_STRUCT_FORMAT,
    build_dukascopy_hour_url,
    decode_dukascopy_bi5,
    fetch_dukascopy_hour,
)


def _build_synthetic_bi5() -> bytes:
    """Create a synthetic LZMA-compressed 3-tick .bi5 payload."""
    records = [
        (125, 105432, 105420, 1.5, 2.25),
        (1500, 105440, 105425, 3.0, 1.0),
        (59999, 105410, 105395, 0.75, 4.5),
    ]
    raw_chunks: list[bytes] = []
    for ms_offset, ask_raw, bid_raw, ask_vol, bid_vol in records:
        raw_chunks.append(
            struct.pack(DUKASCOPY_STRUCT_FORMAT, ms_offset, ask_raw, bid_raw, ask_vol, bid_vol)
        )
    return lzma.compress(b"".join(raw_chunks))


def test_build_dukascopy_hour_url_uses_zero_indexed_month() -> None:
    """Verify Dukascopy URL formats January as '00' and December as '11'."""
    # Arrange
    jan_hour = datetime(2026, 1, 15, 14, 0, tzinfo=UTC)
    dec_hour = datetime(2026, 12, 2, 9, 0, tzinfo=UTC)

    # Act
    jan_url = build_dukascopy_hour_url("EURUSD", jan_hour)
    dec_url = build_dukascopy_hour_url("EURUSD", dec_hour)

    # Assert
    assert jan_url == "https://datafeed.dukascopy.com/datafeed/EURUSD/2026/00/15/14h_ticks.bi5"
    assert dec_url == "https://datafeed.dukascopy.com/datafeed/EURUSD/2026/11/02/09h_ticks.bi5"


def test_decode_dukascopy_bi5_unpacks_ticks_to_polars() -> None:
    """Verify LZMA decompression and Big-Endian tick unpacking into Polars DataFrame."""
    # Arrange
    compressed = _build_synthetic_bi5()
    hour_utc = datetime(2026, 12, 2, 14, 0, tzinfo=UTC)

    # Act
    df = decode_dukascopy_bi5(compressed, hour_utc, point_divisor=100_000.0)

    # Assert
    assert df.schema == pl.Schema(DUKASCOPY_SCHEMA)
    assert df.height == 3
    assert df["ts_utc"][0] == datetime(2026, 12, 2, 14, 0, 0, 125_000, tzinfo=UTC)
    assert df["bid"][0] == 1.05420
    assert df["ask"][0] == 1.05432
    assert df["bid_vol"][0] == 2.25
    assert df["ask_vol"][0] == 1.5


def test_decode_dukascopy_bi5_empty_bytes_returns_empty_typed_df() -> None:
    """Verify empty response bytes return a 0-row DataFrame with DUKASCOPY_SCHEMA."""
    # Arrange
    hour_utc = datetime(2026, 12, 5, 10, 0, tzinfo=UTC)

    # Act
    df = decode_dukascopy_bi5(b"", hour_utc, point_divisor=100_000.0)

    # Assert
    assert df.height == 0
    assert df.schema == pl.Schema(DUKASCOPY_SCHEMA)


async def test_fetch_dukascopy_hour_handles_200_and_404() -> None:
    """Verify fetch_dukascopy_hour decodes 200 OK and returns empty DataFrame on 404."""
    # Arrange
    compressed = _build_synthetic_bi5()
    weekday_hour = datetime(2026, 12, 2, 14, 0, tzinfo=UTC)
    weekend_hour = datetime(2026, 12, 5, 14, 0, tzinfo=UTC)

    def handler(request: httpx.Request) -> httpx.Response:
        if "/2026/11/02/14h_ticks.bi5" in request.url.path:
            return httpx.Response(200, content=compressed)
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)

    # Act
    async with httpx.AsyncClient(transport=transport) as client:
        ticks_df = await fetch_dukascopy_hour(client, "EURUSD", weekday_hour, base_delay_sec=0.0)
        empty_df = await fetch_dukascopy_hour(client, "EURUSD", weekend_hour, base_delay_sec=0.0)

    # Assert
    assert ticks_df.height == 3
    assert empty_df.height == 0
    assert empty_df.schema == pl.Schema(DUKASCOPY_SCHEMA)
