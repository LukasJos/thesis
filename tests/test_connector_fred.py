"""Unit tests for the FRED macroeconomic API connector."""

from __future__ import annotations

from datetime import UTC, date, datetime

import httpx
import polars as pl
import pytest

from pm_platform.connectors.fred import (
    FRED_SCHEMA,
    fetch_fred_series,
    fetch_fred_series_public_csv,
    parse_fred_csv,
    parse_fred_observations,
)

SAMPLE_FRED_RESPONSE = {
    "realtime_start": "2026-12-04",
    "realtime_end": "2026-12-04",
    "observations": [
        {"date": "2026-12-01", "value": "3.75"},
        {"date": "2026-12-02", "value": "."},
        {"date": "2026-12-03", "value": "3.75"},
    ],
}


def test_parse_fred_observations_maps_missing_dot_to_null() -> None:
    """Verify FRED observations parse to Polars with '.' mapped to null."""
    # Arrange
    payload = SAMPLE_FRED_RESPONSE

    # Act
    df = parse_fred_observations(payload, series_id="DFEDTARU")

    # Assert
    assert df.schema == pl.Schema(FRED_SCHEMA)
    assert df.height == 3
    assert df["ts_utc"][0] == datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    assert df["series_id"].to_list() == ["DFEDTARU", "DFEDTARU", "DFEDTARU"]
    assert df["value"].to_list() == [3.75, None, 3.75]


def test_parse_fred_observations_empty_returns_empty_typed_df() -> None:
    """Verify empty FRED observations list returns a 0-row DataFrame with FRED_SCHEMA."""
    # Arrange
    payload = {"observations": []}

    # Act
    df = parse_fred_observations(payload, series_id="CPIAUCSL")

    # Assert
    assert df.height == 0
    assert df.schema == pl.Schema(FRED_SCHEMA)


async def test_fetch_fred_series_with_date_window() -> None:
    """Verify fetch_fred_series passes query params and parses JSON response."""
    # Arrange
    captured_params: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured_params.update(dict(request.url.params))
        return httpx.Response(200, json=SAMPLE_FRED_RESPONSE)

    transport = httpx.MockTransport(handler)

    # Act
    async with httpx.AsyncClient(transport=transport) as client:
        df = await fetch_fred_series(
            client,
            series_id="DFEDTARU",
            api_key="test_key_123",
            start_date=date(2026, 12, 1),
            end_date=date(2026, 12, 3),
            base_delay_sec=0.0,
        )

    # Assert
    assert captured_params["series_id"] == "DFEDTARU"
    assert captured_params["file_type"] == "json"
    assert captured_params["observation_start"] == "2026-12-01"
    assert captured_params["observation_end"] == "2026-12-03"
    assert df.height == 3


async def test_fetch_fred_series_rejects_empty_api_key() -> None:
    """Verify empty FRED API key raises ValueError before issuing HTTP request."""
    # Arrange
    transport = httpx.MockTransport(lambda _: httpx.Response(500))

    # Act & Assert
    async with httpx.AsyncClient(transport=transport) as client:
        with pytest.raises(ValueError, match="api_key"):
            await fetch_fred_series(client, series_id="DFEDTARU", api_key="   ")


def test_parse_fred_csv_maps_missing_dot_to_null() -> None:
    """Verify public FRED CSV payload parses to Polars with '.' mapped to null."""
    # Arrange
    csv_text = "observation_date,DFEDTARU\n2026-12-01,3.75\n2026-12-02,.\n2026-12-03,3.50\n"

    # Act
    df = parse_fred_csv(csv_text, series_id="DFEDTARU")

    # Assert
    assert df.schema == pl.Schema(FRED_SCHEMA)
    assert df.height == 3
    assert df["ts_utc"][0] == datetime(2026, 12, 1, 0, 0, tzinfo=UTC)
    assert df["series_id"].to_list() == ["DFEDTARU", "DFEDTARU", "DFEDTARU"]
    assert df["value"].to_list() == [3.75, None, 3.5]


async def test_fetch_fred_series_public_csv_passes_series_id() -> None:
    """Verify public FRED CSV fetcher passes id and optional date range params."""
    # Arrange
    captured_params: dict[str, str] = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured_params.update(dict(request.url.params))
        return httpx.Response(
            200,
            text="observation_date,CPIAUCSL\n2026-11-01,315.4\n",
        )

    transport = httpx.MockTransport(handler)

    # Act
    async with httpx.AsyncClient(transport=transport) as client:
        df = await fetch_fred_series_public_csv(
            client,
            series_id="CPIAUCSL",
            start_date=date(2026, 11, 1),
            end_date=date(2026, 12, 1),
            base_delay_sec=0.0,
        )

    # Assert
    assert captured_params["id"] == "CPIAUCSL"
    assert captured_params["cosd"] == "2026-11-01"
    assert captured_params["coed"] == "2026-12-01"
    assert df.height == 1
    assert df["value"].to_list() == [315.4]
