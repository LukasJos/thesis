"""Unit tests for PostgreSQL metadata schema, Alembic migrations, and market sync."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, inspect, select

from pm_platform.config_markets import CanonicalMarket
from pm_platform.storage.db import (
    canonical_markets_table,
    ingestion_runs_table,
    metadata,
    record_ingestion_run,
    sync_markets_to_db,
)


def _sample_market(
    *,
    canonical_id: str = "fed_2027_03_hike_25bps",
    title: str = "Fed hikes 25 bps in March 2027",
    status: str = "active",
    kalshi_taker_bps: int = 70,
) -> CanonicalMarket:
    """Build a minimal valid CanonicalMarket model for DB metadata tests."""
    return CanonicalMarket.model_validate(
        {
            "canonical_id": canonical_id,
            "title": title,
            "category": "monetary_policy",
            "status": status,
            "resolution": {
                "source": "FOMC",
                "criteria": "Target rate increases by 25 bps.",
                "settlement_tz": "America/New_York",
                "expiry_utc": "2027-03-17T18:05:00Z",
                "divergence_notes": "Test note",
            },
            "venues": {
                "polymarket": {
                    "condition_id": "0xabc123",
                    "clob_token_ids": {"yes": "yes_tok_1", "no": "no_tok_1"},
                    "tick_size": 0.01,
                    "fees": {"maker_bps": 0, "taker_bps": 0},
                },
                "kalshi": {
                    "event_ticker": "KXFED-27MAR",
                    "market_ticker": "KXFED-27MAR-H25",
                    "tick_size": 0.01,
                    "fees": {"maker_bps": 0, "taker_bps": kalshi_taker_bps, "settlement_bps": 0},
                },
            },
            "reference_series": {
                "dukascopy": {"symbol": "EURUSD", "timeframe": "tick"},
                "fred": {"series_id": "DFEDTARU", "frequency": "daily"},
            },
        }
    )


def test_alembic_upgrade_and_downgrade_sqlite(tmp_path: Path) -> None:
    """Verify initial Alembic migration creates and drops metadata tables cleanly."""
    # Arrange
    db_path = tmp_path / "alembic_test.db"
    sqlite_url = f"sqlite+pysqlite:///{db_path.as_posix()}"
    repo_root = Path(__file__).resolve().parents[1]

    alembic_cfg = Config(str(repo_root / "alembic.ini"))
    alembic_cfg.set_main_option("script_location", str(repo_root / "migrations"))
    alembic_cfg.set_main_option("sqlalchemy.url", sqlite_url)
    alembic_cfg.attributes["use_config_url"] = True

    # Act: upgrade to head
    command.upgrade(alembic_cfg, "head")

    # Assert: both tables and key columns exist
    engine = create_engine(sqlite_url)
    inspector = inspect(engine)
    tables = set(inspector.get_table_names())
    assert "canonical_markets" in tables
    assert "ingestion_runs" in tables

    market_cols = {col["name"] for col in inspector.get_columns("canonical_markets")}
    assert {"canonical_id", "is_active", "polymarket_condition_id", "kalshi_market_ticker"} <= (
        market_cols
    )

    run_cols = {col["name"] for col in inspector.get_columns("ingestion_runs")}
    assert {"id", "pipeline_name", "source", "partition_date", "status", "rows_written"} <= (
        run_cols
    )

    # Act: downgrade back to base
    engine.dispose()
    command.downgrade(alembic_cfg, "base")

    # Assert: metadata tables are removed
    engine = create_engine(sqlite_url)
    tables_after_downgrade = set(inspect(engine).get_table_names())
    engine.dispose()
    assert "canonical_markets" not in tables_after_downgrade
    assert "ingestion_runs" not in tables_after_downgrade


def test_sync_markets_to_db_is_idempotent_and_updates_existing(tmp_path: Path) -> None:
    """Verify sync_markets_to_db upserts idempotently without duplicating rows."""
    # Arrange
    db_path = tmp_path / "sync_test.db"
    engine = create_engine(f"sqlite+pysqlite:///{db_path.as_posix()}")
    metadata.create_all(engine)
    initial_market = _sample_market()
    first_sync_ts = datetime(2026, 12, 1, 10, 0, 0, tzinfo=UTC)

    # Act: sync twice with identical data
    count_first = sync_markets_to_db(engine, [initial_market], updated_at_utc=first_sync_ts)
    count_second = sync_markets_to_db(engine, [initial_market], updated_at_utc=first_sync_ts)

    # Assert: single row exists
    assert count_first == 1
    assert count_second == 1
    with engine.connect() as conn:
        rows = conn.execute(select(canonical_markets_table)).mappings().all()
    assert len(rows) == 1
    assert rows[0]["is_active"] is True
    assert rows[0]["kalshi_taker_bps"] == 70

    # Act: update title, status, and fee and sync again
    updated_market = _sample_market(
        title="Fed hikes 25 bps in March 2027 (updated)",
        status="paused",
        kalshi_taker_bps=50,
    )
    second_sync_ts = datetime(2026, 12, 2, 12, 0, 0, tzinfo=UTC)
    sync_markets_to_db(engine, [updated_market], updated_at_utc=second_sync_ts)

    # Assert: row is updated in place without duplication
    with engine.connect() as conn:
        updated_rows = conn.execute(select(canonical_markets_table)).mappings().all()
    engine.dispose()
    assert len(updated_rows) == 1
    assert updated_rows[0]["title"] == "Fed hikes 25 bps in March 2027 (updated)"
    assert updated_rows[0]["status"] == "paused"
    assert updated_rows[0]["is_active"] is False
    assert updated_rows[0]["kalshi_taker_bps"] == 50


def test_record_ingestion_run_persists_metadata(tmp_path: Path) -> None:
    """Verify record_ingestion_run inserts a run record and returns its primary key."""
    # Arrange
    db_path = tmp_path / "runs_test.db"
    engine = create_engine(f"sqlite+pysqlite:///{db_path.as_posix()}")
    metadata.create_all(engine)
    started = datetime(2026, 12, 5, 1, 15, 0, tzinfo=UTC)
    finished = datetime(2026, 12, 5, 1, 15, 4, tzinfo=UTC)

    # Act
    run_id = record_ingestion_run(
        engine,
        pipeline_name="silver_prediction_ticks",
        source="polymarket+kalshi",
        partition_date="2026-12-04",
        status="success",
        rows_written=420,
        started_at_utc=started,
        finished_at_utc=finished,
    )

    # Assert
    assert isinstance(run_id, int)
    assert run_id > 0
    with engine.connect() as conn:
        row = (
            conn.execute(
                select(ingestion_runs_table).where(ingestion_runs_table.c.id == run_id),
            )
            .mappings()
            .one()
        )
    engine.dispose()
    assert row["pipeline_name"] == "silver_prediction_ticks"
    assert row["source"] == "polymarket+kalshi"
    assert row["partition_date"] == "2026-12-04"
    assert row["status"] == "success"
    assert row["rows_written"] == 420
