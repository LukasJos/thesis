"""Deterministic schema validation for config/canonical_markets.yaml."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import yaml

CANONICAL_MARKETS_PATH = (
    Path(__file__).resolve().parent.parent / "config" / "canonical_markets.yaml"
)
VALID_STATUSES = {"active", "paused", "resolved", "archived"}


def test_canonical_markets_schema_and_uniqueness() -> None:
    """Verify required fields, unique identifiers, and valid timestamps."""
    # Load YAML configuration directly from the repository without network calls
    raw = CANONICAL_MARKETS_PATH.read_text(encoding="utf-8")
    data = yaml.safe_load(raw)

    assert isinstance(data, dict)
    assert data.get("schema_version") == 1

    markets = data.get("markets")
    assert isinstance(markets, list)
    assert len(markets) >= 10

    seen_canonical_ids: set[str] = set()
    seen_condition_ids: set[str] = set()
    seen_yes_tokens: set[str] = set()
    seen_no_tokens: set[str] = set()
    seen_kalshi_tickers: set[str] = set()

    for market in markets:
        canonical_id = market["canonical_id"]
        assert isinstance(canonical_id, str) and canonical_id.strip()
        assert canonical_id not in seen_canonical_ids
        seen_canonical_ids.add(canonical_id)

        assert isinstance(market["title"], str) and market["title"].strip()
        assert isinstance(market["category"], str) and market["category"].strip()
        assert market["status"] in VALID_STATUSES

        resolution = market["resolution"]
        assert isinstance(resolution["source"], str) and resolution["source"].strip()
        assert isinstance(resolution["criteria"], str) and resolution["criteria"].strip()
        assert isinstance(resolution["settlement_tz"], str) and resolution["settlement_tz"].strip()
        assert isinstance(resolution["divergence_notes"], str)

        expiry_dt = datetime.fromisoformat(resolution["expiry_utc"].replace("Z", "+00:00"))
        assert expiry_dt.tzinfo is not None
        assert expiry_dt.utcoffset() == UTC.utcoffset(expiry_dt)

        polymarket = market["venues"]["polymarket"]
        condition_id = polymarket["condition_id"]
        assert isinstance(condition_id, str) and condition_id.startswith("0x")
        assert condition_id not in seen_condition_ids
        seen_condition_ids.add(condition_id)

        yes_token_id = polymarket["clob_token_ids"]["yes"]
        no_token_id = polymarket["clob_token_ids"]["no"]
        assert isinstance(yes_token_id, str) and yes_token_id.strip()
        assert isinstance(no_token_id, str) and no_token_id.strip()
        assert yes_token_id != no_token_id
        assert yes_token_id not in seen_yes_tokens
        assert no_token_id not in seen_no_tokens
        seen_yes_tokens.add(yes_token_id)
        seen_no_tokens.add(no_token_id)

        assert 0.0 < float(polymarket["tick_size"]) <= 1.0
        assert polymarket["fees"]["maker_bps"] >= 0
        assert polymarket["fees"]["taker_bps"] >= 0

        kalshi = market["venues"]["kalshi"]
        assert isinstance(kalshi["event_ticker"], str) and kalshi["event_ticker"].strip()
        kalshi_ticker = kalshi["market_ticker"]
        assert isinstance(kalshi_ticker, str) and kalshi_ticker.strip()
        assert kalshi_ticker not in seen_kalshi_tickers
        seen_kalshi_tickers.add(kalshi_ticker)

        assert 0.0 < float(kalshi["tick_size"]) <= 1.0
        assert kalshi["fees"]["maker_bps"] >= 0
        assert kalshi["fees"]["taker_bps"] >= 0
        assert kalshi["fees"]["settlement_bps"] >= 0

        # Every market must define at least one reference data source (Dukascopy or FRED)
        reference_series = market["reference_series"]
        has_dukascopy = (
            "dukascopy" in reference_series and reference_series["dukascopy"] is not None
        )
        has_fred = "fred" in reference_series and reference_series["fred"] is not None
        assert has_dukascopy or has_fred

        if has_dukascopy:
            assert (
                isinstance(reference_series["dukascopy"]["symbol"], str)
                and reference_series["dukascopy"]["symbol"].strip()
            )
            assert (
                isinstance(reference_series["dukascopy"]["timeframe"], str)
                and reference_series["dukascopy"]["timeframe"].strip()
            )
        if has_fred:
            assert (
                isinstance(reference_series["fred"]["series_id"], str)
                and reference_series["fred"]["series_id"].strip()
            )
            assert (
                isinstance(reference_series["fred"]["frequency"], str)
                and reference_series["fred"]["frequency"].strip()
            )
