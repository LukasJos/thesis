"""Pure async REST connector for FRED (Federal Reserve Economic Data) API v1."""

from __future__ import annotations

import csv
from datetime import UTC, date, datetime
import io
import logging
from typing import Any

import httpx
import polars as pl

from pm_platform.connectors.http_retry import request_with_retry

logger = logging.getLogger(__name__)

FRED_OBSERVATIONS_URL = "https://api.stlouisfed.org/fred/series/observations"
FRED_PUBLIC_CSV_URL = "https://fred.stlouisfed.org/graph/fredgraph.csv"

FRED_SCHEMA: dict[str, pl.DataType] = {
    "ts_utc": pl.Datetime("ms", "UTC"),
    "series_id": pl.String(),
    "value": pl.Float64(),
}


def _empty_fred_df() -> pl.DataFrame:
    """Return an empty Polars DataFrame with canonical FRED observation schema."""
    return pl.DataFrame(schema=FRED_SCHEMA)


def parse_fred_observations(payload: dict[str, Any], series_id: str) -> pl.DataFrame:
    """Parse FRED /series/observations JSON payload into a Polars DataFrame."""
    observations = payload.get("observations", [])
    if not observations:
        return _empty_fred_df()

    timestamps: list[datetime] = []
    series_ids: list[str] = []
    values: list[float | None] = []

    for row in observations:
        obs_date = date.fromisoformat(str(row["date"]))
        # Daily/monthly FRED series have no time component; normalize to midnight UTC
        ts_utc = datetime(obs_date.year, obs_date.month, obs_date.day, tzinfo=UTC)

        raw_value = str(row.get("value", "")).strip()
        # FRED encodes missing observations (e.g., holidays) as "."
        if raw_value == "" or raw_value == ".":
            parsed_value: float | None = None
        else:
            parsed_value = float(raw_value)

        timestamps.append(ts_utc)
        series_ids.append(series_id)
        values.append(parsed_value)

    return pl.DataFrame(
        {
            "ts_utc": timestamps,
            "series_id": series_ids,
            "value": values,
        },
        schema=FRED_SCHEMA,
    )


async def fetch_fred_series(
    client: httpx.AsyncClient,
    series_id: str,
    api_key: str,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
    max_retries: int = 3,
    base_delay_sec: float = 0.5,
) -> pl.DataFrame:
    """Fetch macroeconomic observations for a FRED series within a date window."""
    if not api_key.strip():
        raise ValueError("FRED api_key must not be empty")

    params: dict[str, str] = {
        "series_id": series_id,
        "api_key": api_key,
        "file_type": "json",
    }
    if start_date is not None:
        params["observation_start"] = start_date.isoformat()
    if end_date is not None:
        params["observation_end"] = end_date.isoformat()

    response = await request_with_retry(
        client,
        "GET",
        FRED_OBSERVATIONS_URL,
        params=params,
        max_retries=max_retries,
        base_delay_sec=base_delay_sec,
    )
    return parse_fred_observations(response.json(), series_id=series_id)


def parse_fred_csv(csv_text: str, series_id: str) -> pl.DataFrame:
    """Parse public FRED fredgraph.csv payload into a Polars DataFrame."""
    reader = csv.reader(io.StringIO(csv_text))
    header = next(reader, None)
    if header is None:
        return _empty_fred_df()

    timestamps: list[datetime] = []
    series_ids: list[str] = []
    values: list[float | None] = []

    for row in reader:
        if len(row) < 2 or not row[0].strip():
            continue
        obs_date = date.fromisoformat(row[0].strip())
        # Public FRED CSV export contains dates only; normalize to midnight UTC
        ts_utc = datetime(obs_date.year, obs_date.month, obs_date.day, tzinfo=UTC)

        raw_value = row[1].strip()
        # Like the JSON API, the CSV export encodes missing values as "."
        if raw_value == "" or raw_value == ".":
            parsed_value: float | None = None
        else:
            parsed_value = float(raw_value)

        timestamps.append(ts_utc)
        series_ids.append(series_id)
        values.append(parsed_value)

    if not timestamps:
        return _empty_fred_df()

    return pl.DataFrame(
        {
            "ts_utc": timestamps,
            "series_id": series_ids,
            "value": values,
        },
        schema=FRED_SCHEMA,
    )


async def fetch_fred_series_public_csv(
    client: httpx.AsyncClient,
    series_id: str,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
    max_retries: int = 3,
    base_delay_sec: float = 0.5,
) -> pl.DataFrame:
    """Fetch macroeconomic observations from the public FRED CSV endpoint without an API key."""
    params: dict[str, str] = {"id": series_id}
    if start_date is not None:
        params["cosd"] = start_date.isoformat()
    if end_date is not None:
        params["coed"] = end_date.isoformat()

    response = await request_with_retry(
        client,
        "GET",
        FRED_PUBLIC_CSV_URL,
        params=params,
        max_retries=max_retries,
        base_delay_sec=base_delay_sec,
    )
    return parse_fred_csv(response.text, series_id=series_id)
