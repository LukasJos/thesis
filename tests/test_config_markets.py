"""Unit tests for Pydantic canonical market loader."""

from __future__ import annotations

from datetime import UTC
from pathlib import Path

from pydantic import ValidationError
import pytest

from pm_platform.config_markets import get_active_markets, load_canonical_markets

REPO_CANONICAL_MARKETS = (
    Path(__file__).resolve().parent.parent / "config" / "canonical_markets.yaml"
)


def test_load_real_canonical_markets() -> None:
    """Verify loading and validation of the repository canonical_markets.yaml."""
    # Arrange
    config_path = REPO_CANONICAL_MARKETS

    # Act
    config = load_canonical_markets(config_path)
    active_markets = get_active_markets(config)

    # Assert
    assert config.schema_version == 1
    assert len(config.markets) == 16
    assert len(active_markets) == 16

    first_market = config.markets[0]
    assert first_market.canonical_id == "fed_2027_03_hike_25bps"
    assert first_market.resolution.expiry_utc.tzinfo == UTC
    assert first_market.venues.polymarket.condition_id.startswith("0x")
    assert first_market.venues.kalshi.market_ticker == "KXFEDDECISION-27MAR-H25"
    assert first_market.reference_series.dukascopy is not None
    assert first_market.reference_series.fred is not None


def test_load_rejects_duplicate_canonical_id(tmp_path: Path) -> None:
    """Verify validation fails when two markets share the same canonical_id."""
    # Arrange
    yaml_content = """
schema_version: 1
markets:
  - canonical_id: dup_market
    title: "Market A"
    category: macro
    status: active
    resolution:
      source: "BLS"
      criteria: "Test"
      settlement_tz: "America/New_York"
      expiry_utc: "2027-06-01T12:00:00Z"
    venues:
      polymarket:
        condition_id: "0xaaa111"
        clob_token_ids:
          "yes": "111"
          "no": "222"
        tick_size: 0.01
        fees:
          maker_bps: 0
          taker_bps: 0
      kalshi:
        event_ticker: "EV1"
        market_ticker: "MK1"
        tick_size: 0.01
        fees:
          maker_bps: 0
          taker_bps: 70
          settlement_bps: 0
    reference_series:
      fred:
        series_id: "CPIAUCSL"
        frequency: "monthly"
  - canonical_id: dup_market
    title: "Market B"
    category: macro
    status: active
    resolution:
      source: "BLS"
      criteria: "Test"
      settlement_tz: "America/New_York"
      expiry_utc: "2027-06-01T12:00:00Z"
    venues:
      polymarket:
        condition_id: "0xbbb222"
        clob_token_ids:
          "yes": "333"
          "no": "444"
        tick_size: 0.01
        fees:
          maker_bps: 0
          taker_bps: 0
      kalshi:
        event_ticker: "EV2"
        market_ticker: "MK2"
        tick_size: 0.01
        fees:
          maker_bps: 0
          taker_bps: 70
          settlement_bps: 0
    reference_series:
      fred:
        series_id: "CPIAUCSL"
        frequency: "monthly"
"""
    invalid_path = tmp_path / "dup.yaml"
    invalid_path.write_text(yaml_content, encoding="utf-8")

    # Act & Assert
    with pytest.raises(ValidationError, match="Duplicate canonical_id"):
        load_canonical_markets(invalid_path)


def test_load_rejects_missing_reference_series(tmp_path: Path) -> None:
    """Verify validation fails when neither dukascopy nor fred is configured."""
    # Arrange
    yaml_content = """
schema_version: 1
markets:
  - canonical_id: missing_ref
    title: "Market without reference"
    category: macro
    status: active
    resolution:
      source: "BLS"
      criteria: "Test"
      settlement_tz: "America/New_York"
      expiry_utc: "2027-06-01T12:00:00Z"
    venues:
      polymarket:
        condition_id: "0xaaa111"
        clob_token_ids:
          "yes": "111"
          "no": "222"
        tick_size: 0.01
        fees:
          maker_bps: 0
          taker_bps: 0
      kalshi:
        event_ticker: "EV1"
        market_ticker: "MK1"
        tick_size: 0.01
        fees:
          maker_bps: 0
          taker_bps: 70
          settlement_bps: 0
    reference_series: {}
"""
    invalid_path = tmp_path / "missing_ref.yaml"
    invalid_path.write_text(yaml_content, encoding="utf-8")

    # Act & Assert
    with pytest.raises(ValidationError, match="At least one of"):
        load_canonical_markets(invalid_path)
