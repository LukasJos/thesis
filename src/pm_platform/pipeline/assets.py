"""Dagster Software-Defined Assets and AssetChecks for the Silver data layer."""

import asyncio
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from dagster import (
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetExecutionContext,
    DailyPartitionsDefinition,
    MaterializeResult,
    asset,
    asset_check,
)
import httpx
import polars as pl

from pm_platform.config import get_settings
from pm_platform.config_markets import get_active_markets, load_canonical_markets
from pm_platform.connectors.dukascopy import fetch_dukascopy_hour
from pm_platform.connectors.fred import fetch_fred_series, fetch_fred_series_public_csv
from pm_platform.pipeline.transforms import (
    build_silver_dukascopy_bars,
    build_silver_fred_observations,
    build_silver_prediction_ticks,
    compact_bronze_partition,
    load_bronze_partition_lazy,
    validate_silver_ticks_quality,
)
from pm_platform.storage.parquet import write_parquet_atomic

# end_offset=1 exposes the in-progress UTC day for manual materialization
DAILY_PARTITIONS = DailyPartitionsDefinition(
    start_date="2026-01-01",
    timezone="UTC",
    end_offset=1,
)


def _closed_utc_hours_for_date(
    partition_date: str,
    *,
    now_utc: datetime | None = None,
) -> list[datetime]:
    """Return all UTC hour start timestamps for partition_date that have already closed."""
    day = date.fromisoformat(partition_date)
    day_start = datetime(day.year, day.month, day.day, tzinfo=UTC)
    reference_now = now_utc if now_utc is not None else datetime.now(tz=UTC)

    closed_hours: list[datetime] = []
    for hour in range(24):
        hour_start = day_start + timedelta(hours=hour)
        # Dukascopy publishes .bi5 files only after the full UTC hour closes
        if hour_start + timedelta(hours=1) <= reference_now:
            closed_hours.append(hour_start)
    return closed_hours


async def _fetch_dukascopy_day_ticks(
    symbols: list[str],
    hours_utc: list[datetime],
    *,
    request_delay_sec: float = 0.5,
) -> dict[str, pl.LazyFrame]:
    """Fetch closed UTC hours for configured Dukascopy symbols sequentially to avoid 429s."""
    if not symbols or not hours_utc:
        return {}

    raw_ticks_by_symbol: dict[str, pl.LazyFrame] = {}

    # Dukascopy datafeed returns HTTP 429 on parallel requests,
    # so hours are fetched sequentially with a short delay.
    async with httpx.AsyncClient(timeout=httpx.Timeout(20.0)) as client:
        for symbol in symbols:
            non_empty_frames: list[pl.DataFrame] = []
            for idx, hour_utc in enumerate(hours_utc):
                if idx > 0 and request_delay_sec > 0:
                    await asyncio.sleep(request_delay_sec)
                frame = await fetch_dukascopy_hour(client, symbol, hour_utc)
                if not frame.is_empty():
                    non_empty_frames.append(frame)
            if non_empty_frames:
                raw_ticks_by_symbol[symbol] = pl.concat(non_empty_frames, how="vertical").lazy()

    return raw_ticks_by_symbol


async def _fetch_fred_all_series(
    series_ids: list[str],
    api_key: str | None,
) -> dict[str, pl.DataFrame]:
    """Fetch observations for all configured FRED series concurrently."""
    if not series_ids:
        return {}

    semaphore = asyncio.Semaphore(4)
    cleaned_key = api_key.strip() if api_key is not None else ""

    async def _fetch_one(client: httpx.AsyncClient, series_id: str) -> tuple[str, pl.DataFrame]:
        async with semaphore:
            if cleaned_key:
                df = await fetch_fred_series(client, series_id, cleaned_key)
            else:
                df = await fetch_fred_series_public_csv(client, series_id)
            return series_id, df

    async with httpx.AsyncClient(timeout=httpx.Timeout(20.0)) as client:
        results = await asyncio.gather(
            *[_fetch_one(client, series_id) for series_id in series_ids],
        )

    return dict(results)


@asset(partitions_def=DAILY_PARTITIONS, group_name="bronze")
def bronze_prediction_compaction(context: AssetExecutionContext) -> MaterializeResult:
    """Compact daily Bronze part_*.parquet files for Polymarket and Kalshi."""
    settings = get_settings()
    partition_date = context.partition_key

    poly_path, poly_rows = compact_bronze_partition(
        settings.bronze_dir, "polymarket", partition_date
    )
    kalshi_path, kalshi_rows = compact_bronze_partition(
        settings.bronze_dir, "kalshi", partition_date
    )

    context.log.info(
        "Compacted Bronze partition %s (polymarket=%d rows, kalshi=%d rows)",
        partition_date,
        poly_rows,
        kalshi_rows,
    )

    return MaterializeResult(
        metadata={
            "partition_date": partition_date,
            "polymarket_rows": poly_rows,
            "kalshi_rows": kalshi_rows,
            "polymarket_path": str(poly_path) if poly_path is not None else "",
            "kalshi_path": str(kalshi_path) if kalshi_path is not None else "",
        }
    )


@asset(
    partitions_def=DAILY_PARTITIONS,
    deps=[bronze_prediction_compaction],
    group_name="silver",
)
def silver_prediction_ticks(context: AssetExecutionContext) -> MaterializeResult:
    """Compact and normalize daily Polymarket and Kalshi Bronze ticks into Silver Parquet."""
    settings = get_settings()
    partition_date = context.partition_key

    polymarket_lf = load_bronze_partition_lazy(settings.bronze_dir, "polymarket", partition_date)
    kalshi_lf = load_bronze_partition_lazy(settings.bronze_dir, "kalshi", partition_date)

    silver_lf = build_silver_prediction_ticks(polymarket_lf, kalshi_lf)
    silver_df = silver_lf.collect()

    target_path = settings.silver_dir / "ticks" / f"date={partition_date}" / "data.parquet"
    write_parquet_atomic(silver_df, target_path)
    context.log.info(
        "Wrote %d Silver prediction ticks for %s to %s",
        silver_df.height,
        partition_date,
        target_path,
    )

    return MaterializeResult(
        metadata={
            "partition_date": partition_date,
            "row_count": silver_df.height,
            "path": str(target_path),
        }
    )


@asset(partitions_def=DAILY_PARTITIONS, group_name="silver")
def silver_dukascopy_reference(context: AssetExecutionContext) -> MaterializeResult:
    """Download closed UTC hours of Dukascopy ticks and store 1-minute Silver bars."""
    settings = get_settings()
    partition_date = context.partition_key

    canonical_config = load_canonical_markets(settings.config_dir / "canonical_markets.yaml")
    active_markets = get_active_markets(canonical_config)
    symbols = sorted(
        {
            market.reference_series.dukascopy.symbol.upper()
            for market in active_markets
            if market.reference_series.dukascopy is not None
        }
    )

    closed_hours = _closed_utc_hours_for_date(partition_date)
    raw_ticks_by_symbol = asyncio.run(_fetch_dukascopy_day_ticks(symbols, closed_hours))

    silver_df = build_silver_dukascopy_bars(raw_ticks_by_symbol, bar_interval="1m").collect()
    target_path = (
        settings.silver_dir / "reference" / "dukascopy" / f"date={partition_date}" / "data.parquet"
    )
    write_parquet_atomic(silver_df, target_path)
    context.log.info(
        "Wrote %d Silver Dukascopy bars (%d symbols) for %s to %s",
        silver_df.height,
        len(symbols),
        partition_date,
        target_path,
    )

    return MaterializeResult(
        metadata={
            "partition_date": partition_date,
            "symbols": symbols,
            "row_count": silver_df.height,
            "path": str(target_path),
        }
    )


@asset(group_name="silver")
def silver_fred_reference(context: AssetExecutionContext) -> MaterializeResult:
    """Download configured FRED macroeconomic series and store normalized Silver Parquet files."""
    settings = get_settings()
    api_key = settings.fred_api_key.get_secret_value().strip() if settings.fred_api_key else ""
    if api_key:
        context.log.info("Fetching FRED series using FRED_API_KEY (JSON API v1).")
    else:
        context.log.info(
            "FRED_API_KEY is not set; falling back to public FRED CSV endpoint (fredgraph.csv)."
        )

    canonical_config = load_canonical_markets(settings.config_dir / "canonical_markets.yaml")
    active_markets = get_active_markets(canonical_config)
    series_ids = sorted(
        {
            market.reference_series.fred.series_id
            for market in active_markets
            if market.reference_series.fred is not None
        }
    )

    raw_by_series = asyncio.run(_fetch_fred_all_series(series_ids, api_key))

    fred_dir = settings.silver_dir / "reference" / "fred"
    total_rows = 0
    for series_id in series_ids:
        raw_df = raw_by_series[series_id]
        silver_df = build_silver_fred_observations(raw_df.lazy()).collect()
        target_path = fred_dir / f"{series_id}.parquet"
        write_parquet_atomic(silver_df, target_path)
        total_rows += silver_df.height

    context.log.info(
        "Wrote %d total Silver FRED rows across %d series to %s",
        total_rows,
        len(series_ids),
        fred_dir,
    )

    return MaterializeResult(
        metadata={
            "series_ids": series_ids,
            "total_rows": total_rows,
            "output_dir": str(fred_dir),
        }
    )


def _load_silver_ticks_metrics(partition_date: str) -> tuple[Path, dict[str, int] | None]:
    """Read Silver prediction ticks Parquet for one partition and compute quality metrics."""
    settings = get_settings()
    target_path = settings.silver_dir / "ticks" / f"date={partition_date}" / "data.parquet"
    if not target_path.is_file():
        return target_path, None

    metrics = validate_silver_ticks_quality(pl.scan_parquet(target_path))
    return target_path, metrics


@asset_check(asset=silver_prediction_ticks, partitions_def=DAILY_PARTITIONS)
def check_silver_ticks_non_empty(context: AssetCheckExecutionContext) -> AssetCheckResult:
    """Verify that the Silver ticks partition contains at least one row."""
    target_path, metrics = _load_silver_ticks_metrics(context.partition_key)
    if metrics is None:
        return AssetCheckResult(
            passed=False,
            metadata={"reason": "parquet_missing", "path": str(target_path)},
        )

    row_count = metrics["row_count"]
    return AssetCheckResult(
        passed=row_count > 0,
        metadata={"row_count": row_count, "path": str(target_path)},
    )


@asset_check(asset=silver_prediction_ticks, partitions_def=DAILY_PARTITIONS)
def check_silver_ticks_prices_in_unit_interval(
    context: AssetCheckExecutionContext,
) -> AssetCheckResult:
    """Verify that all Silver tick prices lie within [0.0, 1.0]."""
    target_path, metrics = _load_silver_ticks_metrics(context.partition_key)
    if metrics is None:
        return AssetCheckResult(
            passed=False,
            metadata={"reason": "parquet_missing", "path": str(target_path)},
        )

    out_of_range = metrics["out_of_range_price_count"]
    return AssetCheckResult(
        passed=out_of_range == 0,
        metadata={"out_of_range_price_count": out_of_range, "path": str(target_path)},
    )


@asset_check(asset=silver_prediction_ticks, partitions_def=DAILY_PARTITIONS)
def check_silver_ticks_no_null_ts_utc(context: AssetCheckExecutionContext) -> AssetCheckResult:
    """Verify that Silver ticks contain zero null ts_utc timestamps."""
    target_path, metrics = _load_silver_ticks_metrics(context.partition_key)
    if metrics is None:
        return AssetCheckResult(
            passed=False,
            metadata={"reason": "parquet_missing", "path": str(target_path)},
        )

    null_ts_count = metrics["null_ts_count"]
    return AssetCheckResult(
        passed=null_ts_count == 0,
        metadata={"null_ts_count": null_ts_count, "path": str(target_path)},
    )
