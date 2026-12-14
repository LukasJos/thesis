"""Pydantic models and YAML loader for canonical market mappings."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field, model_validator
import yaml


class ResolutionConfig(BaseModel):
    """Settlement metadata and expiration timestamp for a canonical market."""

    source: str = Field(min_length=1)
    criteria: str = Field(min_length=1)
    settlement_tz: str = Field(min_length=1)
    expiry_utc: datetime
    divergence_notes: str = ""

    @model_validator(mode="after")
    def validate_utc_expiry(self) -> ResolutionConfig:
        """Ensure expiry_utc is timezone-aware and normalized to UTC."""
        # YAML may parse timestamps with an offset or 'Z'; require explicit UTC
        if self.expiry_utc.tzinfo is None or self.expiry_utc.utcoffset() != UTC.utcoffset(
            self.expiry_utc
        ):
            raise ValueError("expiry_utc must be a timezone-aware UTC datetime")
        return self


class ClobTokenIds(BaseModel):
    """Polymarket CLOB token identifiers for YES and NO outcomes."""

    yes: str = Field(min_length=1)
    no: str = Field(min_length=1)

    @model_validator(mode="after")
    def validate_distinct_tokens(self) -> ClobTokenIds:
        """Ensure YES and NO token IDs are distinct."""
        if self.yes == self.no:
            raise ValueError("Polymarket YES and NO token IDs must differ")
        return self


class PolymarketFees(BaseModel):
    """Polymarket maker and taker fees in basis points."""

    maker_bps: int = Field(ge=0)
    taker_bps: int = Field(ge=0)


class PolymarketVenueConfig(BaseModel):
    """Polymarket-specific contract identifiers and trading parameters."""

    condition_id: str = Field(min_length=3)
    clob_token_ids: ClobTokenIds
    tick_size: float = Field(gt=0.0, le=1.0)
    fees: PolymarketFees

    @model_validator(mode="after")
    def validate_condition_id_prefix(self) -> PolymarketVenueConfig:
        """Ensure Polymarket condition_id uses hex format starting with 0x."""
        if not self.condition_id.startswith("0x"):
            raise ValueError("Polymarket condition_id must start with '0x'")
        return self


class KalshiFees(BaseModel):
    """Kalshi maker, taker, and settlement fees in basis points."""

    maker_bps: int = Field(ge=0)
    taker_bps: int = Field(ge=0)
    settlement_bps: int = Field(ge=0)


class KalshiVenueConfig(BaseModel):
    """Kalshi-specific event/market tickers and trading parameters."""

    event_ticker: str = Field(min_length=1)
    market_ticker: str = Field(min_length=1)
    tick_size: float = Field(gt=0.0, le=1.0)
    fees: KalshiFees


class VenuesConfig(BaseModel):
    """Venue mappings for a canonical market across Polymarket and Kalshi."""

    polymarket: PolymarketVenueConfig
    kalshi: KalshiVenueConfig


class DukascopySeriesConfig(BaseModel):
    """Reference tick/bar series configuration for Dukascopy."""

    symbol: str = Field(min_length=1)
    timeframe: str = Field(min_length=1)


class FredSeriesConfig(BaseModel):
    """Reference macroeconomic series configuration for FRED."""

    series_id: str = Field(min_length=1)
    frequency: str = Field(min_length=1)


class ReferenceSeriesConfig(BaseModel):
    """Reference financial and macroeconomic series linked to a market."""

    dukascopy: DukascopySeriesConfig | None = None
    fred: FredSeriesConfig | None = None

    @model_validator(mode="after")
    def validate_at_least_one_reference(self) -> ReferenceSeriesConfig:
        """Ensure at least one reference series (Dukascopy or FRED) is configured."""
        # Every canonical market must link to at least one reference series for lead-lag analysis
        if self.dukascopy is None and self.fred is None:
            raise ValueError("At least one of 'dukascopy' or 'fred' reference_series is required")
        return self


class CanonicalMarket(BaseModel):
    """Single canonical analytical market mapped across venues and references."""

    canonical_id: str = Field(min_length=1)
    title: str = Field(min_length=1)
    category: str = Field(min_length=1)
    status: Literal["active", "paused", "resolved", "archived"]
    resolution: ResolutionConfig
    venues: VenuesConfig
    reference_series: ReferenceSeriesConfig


class CanonicalMarketsConfig(BaseModel):
    """Top-level configuration loaded from config/canonical_markets.yaml."""

    schema_version: Literal[1]
    markets: list[CanonicalMarket] = Field(min_length=1)

    @model_validator(mode="after")
    def validate_unique_identifiers(self) -> CanonicalMarketsConfig:
        """Verify uniqueness of canonical IDs, venue IDs, and CLOB token IDs."""
        seen_canonical_ids: set[str] = set()
        seen_condition_ids: set[str] = set()
        seen_yes_tokens: set[str] = set()
        seen_no_tokens: set[str] = set()
        seen_kalshi_tickers: set[str] = set()

        for market in self.markets:
            if market.canonical_id in seen_canonical_ids:
                raise ValueError(f"Duplicate canonical_id: {market.canonical_id}")
            seen_canonical_ids.add(market.canonical_id)

            poly = market.venues.polymarket
            if poly.condition_id in seen_condition_ids:
                raise ValueError(f"Duplicate Polymarket condition_id: {poly.condition_id}")
            seen_condition_ids.add(poly.condition_id)

            if poly.clob_token_ids.yes in seen_yes_tokens:
                raise ValueError(f"Duplicate Polymarket YES token ID: {poly.clob_token_ids.yes}")
            seen_yes_tokens.add(poly.clob_token_ids.yes)

            if poly.clob_token_ids.no in seen_no_tokens:
                raise ValueError(f"Duplicate Polymarket NO token ID: {poly.clob_token_ids.no}")
            seen_no_tokens.add(poly.clob_token_ids.no)

            kalshi_ticker = market.venues.kalshi.market_ticker
            if kalshi_ticker in seen_kalshi_tickers:
                raise ValueError(f"Duplicate Kalshi market_ticker: {kalshi_ticker}")
            seen_kalshi_tickers.add(kalshi_ticker)

        return self


def load_canonical_markets(path: Path) -> CanonicalMarketsConfig:
    """Load and validate canonical market mappings from a YAML file."""
    raw_text = path.read_text(encoding="utf-8")
    raw_data = yaml.safe_load(raw_text)
    if not isinstance(raw_data, dict):
        raise ValueError(f"Expected YAML mapping at top level in {path}")
    return CanonicalMarketsConfig.model_validate(raw_data)


def get_active_markets(config: CanonicalMarketsConfig) -> list[CanonicalMarket]:
    """Return only markets with status == 'active'."""
    active_markets: list[CanonicalMarket] = []
    for market in config.markets:
        if market.status == "active":
            active_markets.append(market)
    return active_markets
