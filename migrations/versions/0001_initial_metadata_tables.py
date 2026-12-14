"""Create canonical_markets and ingestion_runs metadata tables.

Revision ID: 0001_initial_metadata_tables
Revises:
Create Date: 2026-12-05 17:40:00

"""

from __future__ import annotations

from collections.abc import Sequence

from alembic import op
import sqlalchemy as sa

revision: str = "0001_initial_metadata_tables"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create initial metadata tables for canonical markets and ingestion runs."""
    op.create_table(
        "canonical_markets",
        sa.Column("canonical_id", sa.String(length=128), nullable=False),
        sa.Column("title", sa.String(length=512), nullable=False),
        sa.Column("category", sa.String(length=128), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False),
        sa.Column("resolution_source", sa.String(length=256), nullable=False),
        sa.Column("resolution_criteria", sa.Text(), nullable=False),
        sa.Column("settlement_tz", sa.String(length=64), nullable=False),
        sa.Column("expiry_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("divergence_notes", sa.Text(), server_default="", nullable=False),
        sa.Column("polymarket_condition_id", sa.String(length=128), nullable=False),
        sa.Column("polymarket_yes_token_id", sa.String(length=128), nullable=False),
        sa.Column("polymarket_no_token_id", sa.String(length=128), nullable=False),
        sa.Column("polymarket_tick_size", sa.Float(), nullable=False),
        sa.Column("polymarket_maker_bps", sa.Integer(), nullable=False),
        sa.Column("polymarket_taker_bps", sa.Integer(), nullable=False),
        sa.Column("kalshi_event_ticker", sa.String(length=128), nullable=False),
        sa.Column("kalshi_market_ticker", sa.String(length=128), nullable=False),
        sa.Column("kalshi_tick_size", sa.Float(), nullable=False),
        sa.Column("kalshi_maker_bps", sa.Integer(), nullable=False),
        sa.Column("kalshi_taker_bps", sa.Integer(), nullable=False),
        sa.Column("kalshi_settlement_bps", sa.Integer(), nullable=False),
        sa.Column("dukascopy_symbol", sa.String(length=64), nullable=True),
        sa.Column("dukascopy_timeframe", sa.String(length=32), nullable=True),
        sa.Column("fred_series_id", sa.String(length=64), nullable=True),
        sa.Column("fred_frequency", sa.String(length=32), nullable=True),
        sa.Column("updated_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("canonical_id"),
        sa.UniqueConstraint("kalshi_market_ticker"),
        sa.UniqueConstraint("polymarket_condition_id"),
        sa.UniqueConstraint("polymarket_no_token_id"),
        sa.UniqueConstraint("polymarket_yes_token_id"),
    )
    op.create_index(
        "ix_canonical_markets_status",
        "canonical_markets",
        ["status"],
        unique=False,
    )

    op.create_table(
        "ingestion_runs",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("pipeline_name", sa.String(length=128), nullable=False),
        sa.Column("source", sa.String(length=64), nullable=False),
        sa.Column("partition_date", sa.String(length=10), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("rows_written", sa.Integer(), server_default="0", nullable=False),
        sa.Column("started_at_utc", sa.DateTime(timezone=True), nullable=False),
        sa.Column("finished_at_utc", sa.DateTime(timezone=True), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_ingestion_runs_partition_date",
        "ingestion_runs",
        ["partition_date"],
        unique=False,
    )
    op.create_index(
        "ix_ingestion_runs_pipeline_name",
        "ingestion_runs",
        ["pipeline_name"],
        unique=False,
    )


def downgrade() -> None:
    """Drop initial metadata tables."""
    op.drop_index("ix_ingestion_runs_pipeline_name", table_name="ingestion_runs")
    op.drop_index("ix_ingestion_runs_partition_date", table_name="ingestion_runs")
    op.drop_table("ingestion_runs")

    op.drop_index("ix_canonical_markets_status", table_name="canonical_markets")
    op.drop_table("canonical_markets")
