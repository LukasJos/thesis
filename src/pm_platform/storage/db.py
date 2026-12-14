"""PostgreSQL metadata schema and idempotent synchronization helpers."""

from __future__ import annotations

from datetime import UTC, datetime
import logging
from typing import Any

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Engine,
    Float,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from pm_platform.config import Settings, get_settings
from pm_platform.config_markets import CanonicalMarket, load_canonical_markets

logger = logging.getLogger(__name__)

metadata = MetaData()

canonical_markets_table = Table(
    "canonical_markets",
    metadata,
    Column("canonical_id", String(128), primary_key=True),
    Column("title", String(512), nullable=False),
    Column("category", String(128), nullable=False),
    Column("status", String(32), nullable=False, index=True),
    Column("is_active", Boolean, nullable=False),
    Column("resolution_source", String(256), nullable=False),
    Column("resolution_criteria", Text, nullable=False),
    Column("settlement_tz", String(64), nullable=False),
    Column("expiry_utc", DateTime(timezone=True), nullable=False),
    Column("divergence_notes", Text, nullable=False, server_default=""),
    Column("polymarket_condition_id", String(128), nullable=False, unique=True),
    Column("polymarket_yes_token_id", String(128), nullable=False, unique=True),
    Column("polymarket_no_token_id", String(128), nullable=False, unique=True),
    Column("polymarket_tick_size", Float, nullable=False),
    Column("polymarket_maker_bps", Integer, nullable=False),
    Column("polymarket_taker_bps", Integer, nullable=False),
    Column("kalshi_event_ticker", String(128), nullable=False),
    Column("kalshi_market_ticker", String(128), nullable=False, unique=True),
    Column("kalshi_tick_size", Float, nullable=False),
    Column("kalshi_maker_bps", Integer, nullable=False),
    Column("kalshi_taker_bps", Integer, nullable=False),
    Column("kalshi_settlement_bps", Integer, nullable=False),
    Column("dukascopy_symbol", String(64), nullable=True),
    Column("dukascopy_timeframe", String(32), nullable=True),
    Column("fred_series_id", String(64), nullable=True),
    Column("fred_frequency", String(32), nullable=True),
    Column("updated_at_utc", DateTime(timezone=True), nullable=False),
)

ingestion_runs_table = Table(
    "ingestion_runs",
    metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("pipeline_name", String(128), nullable=False, index=True),
    Column("source", String(64), nullable=False),
    Column("partition_date", String(10), nullable=True, index=True),
    Column("status", String(32), nullable=False),
    Column("rows_written", Integer, nullable=False, server_default="0"),
    Column("started_at_utc", DateTime(timezone=True), nullable=False),
    Column("finished_at_utc", DateTime(timezone=True), nullable=True),
    Column("error_message", Text, nullable=True),
)


def create_db_engine(dsn: str | None = None) -> Engine:
    """Create a SQLAlchemy engine using the provided DSN or configured settings."""
    target_dsn = dsn if dsn is not None else get_settings().postgres_dsn
    # pool_pre_ping validates connections before queries to recover from DB container restarts
    return create_engine(target_dsn, pool_pre_ping=True)


def market_to_db_row(
    market: CanonicalMarket,
    *,
    updated_at_utc: datetime,
) -> dict[str, Any]:
    """Flatten a CanonicalMarket model into a row dict for canonical_markets."""
    poly = market.venues.polymarket
    kalshi = market.venues.kalshi
    dukascopy = market.reference_series.dukascopy
    fred = market.reference_series.fred

    return {
        "canonical_id": market.canonical_id,
        "title": market.title,
        "category": market.category,
        "status": market.status,
        "is_active": market.status == "active",
        "resolution_source": market.resolution.source,
        "resolution_criteria": market.resolution.criteria,
        "settlement_tz": market.resolution.settlement_tz,
        "expiry_utc": market.resolution.expiry_utc,
        "divergence_notes": market.resolution.divergence_notes,
        "polymarket_condition_id": poly.condition_id,
        "polymarket_yes_token_id": poly.clob_token_ids.yes,
        "polymarket_no_token_id": poly.clob_token_ids.no,
        "polymarket_tick_size": poly.tick_size,
        "polymarket_maker_bps": poly.fees.maker_bps,
        "polymarket_taker_bps": poly.fees.taker_bps,
        "kalshi_event_ticker": kalshi.event_ticker,
        "kalshi_market_ticker": kalshi.market_ticker,
        "kalshi_tick_size": kalshi.tick_size,
        "kalshi_maker_bps": kalshi.fees.maker_bps,
        "kalshi_taker_bps": kalshi.fees.taker_bps,
        "kalshi_settlement_bps": kalshi.fees.settlement_bps,
        "dukascopy_symbol": dukascopy.symbol if dukascopy is not None else None,
        "dukascopy_timeframe": dukascopy.timeframe if dukascopy is not None else None,
        "fred_series_id": fred.series_id if fred is not None else None,
        "fred_frequency": fred.frequency if fred is not None else None,
        "updated_at_utc": updated_at_utc,
    }


def sync_markets_to_db(
    engine: Engine,
    markets: list[CanonicalMarket],
    *,
    updated_at_utc: datetime | None = None,
) -> int:
    """Idempotently upsert canonical markets into the canonical_markets table."""
    if not markets:
        return 0

    sync_ts = updated_at_utc if updated_at_utc is not None else datetime.now(tz=UTC)
    dialect_name = engine.dialect.name
    if dialect_name not in {"postgresql", "sqlite"}:
        raise ValueError(f"Unsupported database dialect for upsert: {dialect_name}")

    rows = [market_to_db_row(market, updated_at_utc=sync_ts) for market in markets]

    # Native ON CONFLICT DO UPDATE for both PostgreSQL and SQLite (tests)
    # ensures idempotent synchronization without deleting related rows.
    with engine.begin() as conn:
        for row in rows:
            update_cols = {col: val for col, val in row.items() if col != "canonical_id"}
            if dialect_name == "postgresql":
                stmt = (
                    pg_insert(canonical_markets_table)
                    .values(**row)
                    .on_conflict_do_update(
                        index_elements=["canonical_id"],
                        set_=update_cols,
                    )
                )
            else:
                stmt = (
                    sqlite_insert(canonical_markets_table)
                    .values(**row)
                    .on_conflict_do_update(
                        index_elements=["canonical_id"],
                        set_=update_cols,
                    )
                )
            conn.execute(stmt)

    logger.info("Synchronized %d canonical markets into %s.", len(rows), dialect_name)
    return len(rows)


def sync_markets_from_config(
    settings: Settings | None = None,
    *,
    engine: Engine | None = None,
) -> int:
    """Load canonical_markets.yaml from settings and sync all markets to the database."""
    active_settings = settings if settings is not None else get_settings()
    config_path = active_settings.config_dir / "canonical_markets.yaml"
    canonical_config = load_canonical_markets(config_path)

    active_engine = engine if engine is not None else create_db_engine(active_settings.postgres_dsn)
    return sync_markets_to_db(active_engine, canonical_config.markets)


def record_ingestion_run(
    engine: Engine,
    *,
    pipeline_name: str,
    source: str,
    status: str,
    rows_written: int = 0,
    partition_date: str | None = None,
    started_at_utc: datetime | None = None,
    finished_at_utc: datetime | None = None,
    error_message: str | None = None,
) -> int:
    """Insert an ingestion run summary record and return its generated primary key."""
    started_ts = started_at_utc if started_at_utc is not None else datetime.now(tz=UTC)
    stmt = (
        ingestion_runs_table.insert()
        .values(
            pipeline_name=pipeline_name,
            source=source,
            partition_date=partition_date,
            status=status,
            rows_written=rows_written,
            started_at_utc=started_ts,
            finished_at_utc=finished_at_utc,
            error_message=error_message,
        )
        .returning(ingestion_runs_table.c.id)
    )
    with engine.begin() as conn:
        inserted_id = conn.execute(stmt).scalar_one()
    return int(inserted_id)
