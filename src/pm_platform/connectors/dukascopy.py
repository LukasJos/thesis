"""Pure async connector for Dukascopy historical .bi5 tick data."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
import logging
import lzma
import struct

import httpx
import polars as pl

from pm_platform.connectors.http_retry import request_with_retry

logger = logging.getLogger(__name__)

DUKASCOPY_BASE_URL = "https://datafeed.dukascopy.com/datafeed"
DUKASCOPY_RECORD_SIZE = 20
DUKASCOPY_STRUCT_FORMAT = ">IIIff"

DUKASCOPY_POINT_DIVISORS: dict[str, float] = {
    "EURUSD": 100_000.0,
    "GBPUSD": 100_000.0,
    "USDJPY": 1_000.0,
    "XAUUSD": 1_000.0,
    "USA500IDXUSD": 1_000.0,
    "LIGHTCMDUSD": 1_000.0,
    "BTCUSD": 10.0,
}

DUKASCOPY_SCHEMA: dict[str, pl.DataType] = {
    "ts_utc": pl.Datetime("ms", "UTC"),
    "bid": pl.Float64(),
    "ask": pl.Float64(),
    "bid_vol": pl.Float64(),
    "ask_vol": pl.Float64(),
}


def _empty_dukascopy_df() -> pl.DataFrame:
    """Return an empty Polars DataFrame with canonical Dukascopy tick schema."""
    return pl.DataFrame(schema=DUKASCOPY_SCHEMA)


def _normalize_hour_utc(hour_utc: datetime) -> datetime:
    """Validate and truncate a timezone-aware datetime to the start of its UTC hour."""
    if hour_utc.tzinfo is None:
        raise ValueError("hour_utc must be timezone-aware")
    utc_dt = hour_utc.astimezone(UTC)
    return utc_dt.replace(minute=0, second=0, microsecond=0)


def build_dukascopy_hour_url(symbol: str, hour_utc: datetime) -> str:
    """Build the Dukascopy .bi5 URL for one UTC hour (months are zero-indexed)."""
    normalized_hour = _normalize_hour_utc(hour_utc)
    # Dukascopy uses 0-indexed months (00 = January, 11 = December)
    zero_indexed_month = normalized_hour.month - 1
    return (
        f"{DUKASCOPY_BASE_URL}/{symbol.upper()}/"
        f"{normalized_hour.year:04d}/{zero_indexed_month:02d}/"
        f"{normalized_hour.day:02d}/{normalized_hour.hour:02d}h_ticks.bi5"
    )


def decode_dukascopy_bi5(
    compressed_bytes: bytes,
    hour_utc: datetime,
    point_divisor: float,
) -> pl.DataFrame:
    """Decompress and unpack a Dukascopy .bi5 tick buffer into a Polars DataFrame."""
    if point_divisor <= 0.0:
        raise ValueError(f"point_divisor must be positive, got {point_divisor}")

    if not compressed_bytes:
        return _empty_dukascopy_df()

    normalized_hour = _normalize_hour_utc(hour_utc)
    raw_bytes = lzma.decompress(compressed_bytes)
    if not raw_bytes:
        return _empty_dukascopy_df()

    if len(raw_bytes) % DUKASCOPY_RECORD_SIZE != 0:
        raise ValueError(
            f"Corrupted Dukascopy payload: byte length {len(raw_bytes)} is not a multiple of 20"
        )

    timestamps: list[datetime] = []
    bids: list[float] = []
    asks: list[float] = []
    bid_vols: list[float] = []
    ask_vols: list[float] = []

    record_count = len(raw_bytes) // DUKASCOPY_RECORD_SIZE
    for index in range(record_count):
        start = index * DUKASCOPY_RECORD_SIZE
        end = start + DUKASCOPY_RECORD_SIZE
        ms_offset, ask_raw, bid_raw, ask_vol, bid_vol = struct.unpack(
            DUKASCOPY_STRUCT_FORMAT,
            raw_bytes[start:end],
        )
        # UTC timestamp is the hour start plus the millisecond offset
        timestamps.append(normalized_hour + timedelta(milliseconds=ms_offset))
        bids.append(bid_raw / point_divisor)
        asks.append(ask_raw / point_divisor)
        bid_vols.append(float(bid_vol))
        ask_vols.append(float(ask_vol))

    return pl.DataFrame(
        {
            "ts_utc": timestamps,
            "bid": bids,
            "ask": asks,
            "bid_vol": bid_vols,
            "ask_vol": ask_vols,
        },
        schema=DUKASCOPY_SCHEMA,
    )


async def fetch_dukascopy_hour(
    client: httpx.AsyncClient,
    symbol: str,
    hour_utc: datetime,
    *,
    point_divisor: float | None = None,
    max_retries: int = 3,
    base_delay_sec: float = 0.5,
) -> pl.DataFrame:
    """Download and decode one closed UTC hour of Dukascopy .bi5 tick data."""
    upper_symbol = symbol.upper()
    divisor = point_divisor
    if divisor is None:
        if upper_symbol not in DUKASCOPY_POINT_DIVISORS:
            raise ValueError(f"Unknown Dukascopy point divisor for symbol '{upper_symbol}'")
        divisor = DUKASCOPY_POINT_DIVISORS[upper_symbol]

    url = build_dukascopy_hour_url(upper_symbol, hour_utc)
    try:
        response = await request_with_retry(
            client,
            "GET",
            url,
            max_retries=max_retries,
            base_delay_sec=base_delay_sec,
        )
    except httpx.HTTPStatusError as exc:
        # Missing hours (e.g., weekends or holidays) return HTTP 404 and map to an empty DataFrame
        if exc.response.status_code == 404:
            logger.info("No Dukascopy .bi5 data (404) at %s", url)
            return _empty_dukascopy_df()
        raise

    return decode_dukascopy_bi5(response.content, hour_utc, divisor)
