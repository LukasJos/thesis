"""Pure async connectors for prediction markets and reference financial data."""

from pm_platform.connectors.dukascopy import (
    DUKASCOPY_POINT_DIVISORS,
    DUKASCOPY_SCHEMA,
    build_dukascopy_hour_url,
    decode_dukascopy_bi5,
    fetch_dukascopy_hour,
)
from pm_platform.connectors.fred import (
    FRED_SCHEMA,
    fetch_fred_series,
    parse_fred_observations,
)
from pm_platform.connectors.kalshi import (
    KalshiQuote,
    fetch_kalshi_quote,
    fetch_kalshi_quotes_batch,
    normalize_kalshi_price,
    parse_kalshi_market,
    parse_kalshi_orderbook_top,
)
from pm_platform.connectors.polymarket import (
    PolymarketQuote,
    fetch_polymarket_books_batch,
    fetch_polymarket_quote,
    parse_polymarket_book,
    parse_polymarket_volume_24h,
)

__all__ = [
    "DUKASCOPY_POINT_DIVISORS",
    "DUKASCOPY_SCHEMA",
    "FRED_SCHEMA",
    "KalshiQuote",
    "PolymarketQuote",
    "build_dukascopy_hour_url",
    "decode_dukascopy_bi5",
    "fetch_dukascopy_hour",
    "fetch_fred_series",
    "fetch_kalshi_quote",
    "fetch_kalshi_quotes_batch",
    "fetch_polymarket_books_batch",
    "fetch_polymarket_quote",
    "normalize_kalshi_price",
    "parse_fred_observations",
    "parse_kalshi_market",
    "parse_kalshi_orderbook_top",
    "parse_polymarket_book",
    "parse_polymarket_volume_24h",
]
