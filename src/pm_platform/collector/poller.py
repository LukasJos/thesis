"""Lightweight 24/7 async REST poller for Polymarket and Kalshi top-of-book quotes."""

from __future__ import annotations

import asyncio
from collections.abc import Coroutine
import contextlib
from datetime import UTC, datetime
import logging
from pathlib import Path
import signal
import time
from typing import Any

import httpx
import polars as pl

from pm_platform.config import Settings
from pm_platform.config_markets import (
    CanonicalMarket,
    get_active_markets,
    load_canonical_markets,
)
from pm_platform.connectors.kalshi import fetch_kalshi_quote
from pm_platform.connectors.polymarket import fetch_polymarket_quote
from pm_platform.storage.parquet import write_parquet_atomic

logger = logging.getLogger(__name__)

POLYMARKET_BRONZE_SCHEMA: dict[str, pl.DataType] = {
    "ts_utc": pl.Datetime("ms", "UTC"),
    "ingested_at_utc": pl.Datetime("ms", "UTC"),
    "canonical_id": pl.String(),
    "condition_id": pl.String(),
    "token_id": pl.String(),
    "best_bid": pl.Float64(),
    "best_ask": pl.Float64(),
    "mid_price": pl.Float64(),
    "spread": pl.Float64(),
    "volume_24h": pl.Float64(),
}

KALSHI_BRONZE_SCHEMA: dict[str, pl.DataType] = {
    "ts_utc": pl.Datetime("ms", "UTC"),
    "ingested_at_utc": pl.Datetime("ms", "UTC"),
    "canonical_id": pl.String(),
    "market_ticker": pl.String(),
    "event_ticker": pl.String(),
    "best_bid": pl.Float64(),
    "best_ask": pl.Float64(),
    "mid_price": pl.Float64(),
    "spread": pl.Float64(),
    "volume_24h": pl.Float64(),
    "open_interest": pl.Float64(),
}


def _resolve_part_path(partition_dir: Path, flush_ts: datetime) -> Path:
    """Build a unique Bronze part file path without overwriting same-second flushes."""
    base_stem = f"part_{flush_ts.strftime('%H%M%S')}"
    candidate = partition_dir / f"{base_stem}.parquet"
    if not candidate.exists():
        return candidate

    # Ensure a unique filename when multiple flushes happen within the same second
    counter = 1
    while True:
        candidate = partition_dir / f"{base_stem}_{counter}.parquet"
        if not candidate.exists():
            return candidate
        counter += 1


class QuoteBuffer:
    """In-memory buffer holding polled quotes before atomic Bronze Parquet flush."""

    def __init__(self) -> None:
        self.polymarket_rows: list[dict[str, Any]] = []
        self.kalshi_rows: list[dict[str, Any]] = []

    def add_polymarket(self, row: dict[str, Any]) -> None:
        """Append a normalized Polymarket quote row to the buffer."""
        self.polymarket_rows.append(row)

    def add_kalshi(self, row: dict[str, Any]) -> None:
        """Append a normalized Kalshi quote row to the buffer."""
        self.kalshi_rows.append(row)

    def total_rows(self) -> int:
        """Return total number of buffered rows across all sources."""
        return len(self.polymarket_rows) + len(self.kalshi_rows)

    def is_empty(self) -> bool:
        """Return True when no rows are currently buffered."""
        return self.total_rows() == 0

    def _flush_source(
        self,
        source: str,
        rows: list[dict[str, Any]],
        schema: dict[str, pl.DataType],
        bronze_dir: Path,
        flush_ts: datetime,
    ) -> list[Path]:
        """Group rows by UTC date partition and write atomic Parquet files for one source."""
        if not rows:
            return []

        # Partition rows by ingestion UTC date to handle midnight boundaries cleanly
        rows_by_date: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            partition_date = row["ingested_at_utc"].strftime("%Y-%m-%d")
            rows_by_date.setdefault(partition_date, []).append(row)

        written_paths: list[Path] = []
        for partition_date, partition_rows in sorted(rows_by_date.items()):
            partition_dir = bronze_dir / source / f"date={partition_date}"
            target_path = _resolve_part_path(partition_dir, flush_ts)
            df = pl.DataFrame(partition_rows, schema=schema)
            write_parquet_atomic(df, target_path)
            written_paths.append(target_path)

        return written_paths

    def flush_to_bronze(
        self,
        bronze_dir: Path,
        *,
        flush_time_utc: datetime | None = None,
    ) -> list[Path]:
        """Flush buffered rows to date-partitioned Bronze Parquet files atomically."""
        flush_ts = flush_time_utc if flush_time_utc is not None else datetime.now(tz=UTC)
        written_paths: list[Path] = []

        source_batches: list[tuple[str, list[dict[str, Any]], dict[str, pl.DataType]]] = [
            ("polymarket", self.polymarket_rows, POLYMARKET_BRONZE_SCHEMA),
            ("kalshi", self.kalshi_rows, KALSHI_BRONZE_SCHEMA),
        ]

        for source, rows, schema in source_batches:
            if not rows:
                continue
            try:
                source_paths = self._flush_source(source, rows, schema, bronze_dir, flush_ts)
            except Exception:
                # Keep rows buffered on write failure so the next flush can retry
                logger.exception(
                    "Failed to flush %s buffer (%d rows) to Bronze.",
                    source,
                    len(rows),
                )
                continue

            rows.clear()
            written_paths.extend(source_paths)

        return written_paths


async def _poll_polymarket_market(
    client: httpx.AsyncClient,
    market: CanonicalMarket,
    semaphore: asyncio.Semaphore,
    *,
    max_retries: int,
    base_delay_sec: float,
) -> dict[str, Any]:
    """Fetch one Polymarket YES token quote and normalize it into a Bronze row dict."""
    polymarket_config = market.venues.polymarket
    async with semaphore:
        quote = await fetch_polymarket_quote(
            client,
            polymarket_config.clob_token_ids.yes,
            condition_id=polymarket_config.condition_id,
            max_retries=max_retries,
            base_delay_sec=base_delay_sec,
        )

    return {
        "ts_utc": quote.ts_utc,
        "ingested_at_utc": datetime.now(tz=UTC),
        "canonical_id": market.canonical_id,
        "condition_id": quote.condition_id or polymarket_config.condition_id,
        "token_id": quote.token_id or polymarket_config.clob_token_ids.yes,
        "best_bid": quote.best_bid,
        "best_ask": quote.best_ask,
        "mid_price": quote.mid_price,
        "spread": quote.spread,
        "volume_24h": quote.volume_24h,
    }


async def _poll_kalshi_market(
    client: httpx.AsyncClient,
    market: CanonicalMarket,
    semaphore: asyncio.Semaphore,
    *,
    max_retries: int,
    base_delay_sec: float,
) -> dict[str, Any]:
    """Fetch one Kalshi market quote and normalize it into a Bronze row dict."""
    kalshi_config = market.venues.kalshi
    async with semaphore:
        quote = await fetch_kalshi_quote(
            client,
            kalshi_config.market_ticker,
            max_retries=max_retries,
            base_delay_sec=base_delay_sec,
        )

    return {
        "ts_utc": quote.ts_utc,
        "ingested_at_utc": datetime.now(tz=UTC),
        "canonical_id": market.canonical_id,
        "market_ticker": quote.market_ticker or kalshi_config.market_ticker,
        "event_ticker": quote.event_ticker or kalshi_config.event_ticker,
        "best_bid": quote.best_bid,
        "best_ask": quote.best_ask,
        "mid_price": quote.mid_price,
        "spread": quote.spread,
        "volume_24h": quote.volume_24h,
        "open_interest": quote.open_interest,
    }


async def poll_once(
    client: httpx.AsyncClient,
    markets: list[CanonicalMarket],
    buffer: QuoteBuffer,
    *,
    max_concurrency_per_venue: int = 5,
    max_retries: int = 3,
    base_delay_sec: float = 0.5,
) -> tuple[int, int]:
    """Poll all active markets across Polymarket and Kalshi in parallel."""
    if not markets:
        return 0, 0

    # Separate per-venue semaphores protect against rate limits during parallel polling
    poly_semaphore = asyncio.Semaphore(max_concurrency_per_venue)
    kalshi_semaphore = asyncio.Semaphore(max_concurrency_per_venue)

    tasks: list[Coroutine[Any, Any, dict[str, Any]]] = []
    task_metadata: list[tuple[str, str]] = []

    for market in markets:
        tasks.append(
            _poll_polymarket_market(
                client,
                market,
                poly_semaphore,
                max_retries=max_retries,
                base_delay_sec=base_delay_sec,
            )
        )
        task_metadata.append(("polymarket", market.canonical_id))

        tasks.append(
            _poll_kalshi_market(
                client,
                market,
                kalshi_semaphore,
                max_retries=max_retries,
                base_delay_sec=base_delay_sec,
            )
        )
        task_metadata.append(("kalshi", market.canonical_id))

    results = await asyncio.gather(*tasks, return_exceptions=True)

    succeeded = 0
    failed = 0
    for (source, canonical_id), result in zip(task_metadata, results, strict=True):
        if isinstance(result, BaseException):
            # Failure of a single market or venue must not abort the rest of the polling cycle
            failed += 1
            logger.error(
                "Polling failed for source=%s canonical_id=%s: %s",
                source,
                canonical_id,
                result,
            )
            continue

        if source == "polymarket":
            buffer.add_polymarket(result)
        else:
            buffer.add_kalshi(result)
        succeeded += 1

    return succeeded, failed


def _touch_heartbeat(heartbeat_path: Path) -> None:
    """Write the current UTC timestamp to the collector heartbeat file."""
    # Docker healthcheck monitors this file's mtime to detect a stalled polling loop
    try:
        heartbeat_path.parent.mkdir(parents=True, exist_ok=True)
        heartbeat_path.write_text(datetime.now(tz=UTC).isoformat(), encoding="utf-8")
    except OSError:
        logger.warning("Failed to update collector heartbeat at %s", heartbeat_path, exc_info=True)


def _install_signal_handlers(
    loop: asyncio.AbstractEventLoop,
    stop_event: asyncio.Event,
) -> dict[signal.Signals, Any]:
    """Register SIGINT/SIGTERM handlers and return any fallback signal.signal originals."""
    previous_handlers: dict[signal.Signals, Any] = {}

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            # loop.add_signal_handler is unsupported on Windows; fall back to signal.signal
            previous_handlers[sig] = signal.getsignal(sig)

            def _handle_signal(_signum: int, _frame: Any) -> None:
                loop.call_soon_threadsafe(stop_event.set)

            signal.signal(sig, _handle_signal)

    return previous_handlers


async def run_poller(
    settings: Settings,
    *,
    markets: list[CanonicalMarket] | None = None,
    client: httpx.AsyncClient | None = None,
    stop_event: asyncio.Event | None = None,
    install_signal_handlers: bool = True,
    max_retries: int = 3,
    base_delay_sec: float = 0.5,
) -> None:
    """Run the 24/7 async REST polling loop with periodic and shutdown Bronze flushes."""
    if markets is None:
        config_path = settings.config_dir / "canonical_markets.yaml"
        canonical_config = load_canonical_markets(config_path)
        active_markets = get_active_markets(canonical_config)
    else:
        active_markets = markets

    if not active_markets:
        logger.warning("No active markets configured; collector exiting without polling.")
        return

    event = stop_event if stop_event is not None else asyncio.Event()
    loop = asyncio.get_running_loop()
    previous_handlers: dict[signal.Signals, Any] = {}
    if install_signal_handlers:
        previous_handlers = _install_signal_handlers(loop, event)

    owns_client = client is None
    active_client = client if client is not None else httpx.AsyncClient(timeout=httpx.Timeout(15.0))
    buffer = QuoteBuffer()
    last_flush = time.monotonic()

    logger.info(
        "Poller started (env=%s, active_markets=%d, poll_interval=%ss, flush_interval=%ss).",
        settings.app_env,
        len(active_markets),
        settings.poll_interval_sec,
        settings.flush_interval_sec,
    )
    _touch_heartbeat(settings.collector_heartbeat_path)

    try:
        while not event.is_set():
            cycle_started = time.monotonic()
            succeeded, failed = await poll_once(
                active_client,
                active_markets,
                buffer,
                max_retries=max_retries,
                base_delay_sec=base_delay_sec,
            )
            _touch_heartbeat(settings.collector_heartbeat_path)
            logger.info(
                "Poll cycle completed (succeeded=%d, failed=%d, buffered=%d).",
                succeeded,
                failed,
                buffer.total_rows(),
            )

            now_monotonic = time.monotonic()
            if now_monotonic - last_flush >= settings.flush_interval_sec:
                if not buffer.is_empty():
                    flushed_paths = buffer.flush_to_bronze(settings.bronze_dir)
                    logger.info(
                        "Periodic Bronze flush wrote %d file(s): %s",
                        len(flushed_paths),
                        [str(path) for path in flushed_paths],
                    )
                last_flush = now_monotonic

            elapsed = time.monotonic() - cycle_started
            sleep_sec = max(0.0, float(settings.poll_interval_sec) - elapsed)
            if sleep_sec > 0.0 and not event.is_set():
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(event.wait(), timeout=sleep_sec)
    finally:
        if not buffer.is_empty():
            flushed_paths = buffer.flush_to_bronze(settings.bronze_dir)
            logger.info(
                "Graceful shutdown Bronze flush wrote %d file(s): %s",
                len(flushed_paths),
                [str(path) for path in flushed_paths],
            )
        if owns_client:
            await active_client.aclose()
        for sig, prev_handler in previous_handlers.items():
            signal.signal(sig, prev_handler)
