"""Deterministic unit tests for atomic Parquet storage helpers."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from pm_platform.storage.parquet import write_parquet_atomic


def _sample_quotes_df() -> pl.DataFrame:
    """Build a small synthetic quote DataFrame with explicit UTC timestamps."""
    return pl.DataFrame(
        {
            "ts_utc": [
                datetime(2026, 12, 1, 12, 0, 0, tzinfo=UTC),
                datetime(2026, 12, 1, 12, 0, 30, tzinfo=UTC),
            ],
            "canonical_id": ["example_market", "example_market"],
            "mid_price": [0.52, 0.54],
            "volume_usd": [1250.0, 1400.0],
        },
        schema={
            "ts_utc": pl.Datetime("ms", "UTC"),
            "canonical_id": pl.String,
            "mid_price": pl.Float64,
            "volume_usd": pl.Float64,
        },
    )


def test_write_parquet_atomic_dataframe_roundtrip(tmp_path: Path) -> None:
    """Writing a DataFrame atomically produces readable ZSTD Parquet without .tmp leftovers."""
    # Arrange
    target = tmp_path / "bronze" / "quotes.parquet"
    df = _sample_quotes_df()

    # Act
    written_path = write_parquet_atomic(df, target)

    # Assert
    assert written_path == target
    assert target.is_file()
    assert [p.name for p in target.parent.iterdir()] == ["quotes.parquet"]

    loaded = pl.read_parquet(target)
    assert loaded.schema == df.schema
    assert loaded.to_dicts() == df.to_dicts()


def test_write_parquet_atomic_lazyframe_and_overwrite(tmp_path: Path) -> None:
    """Writing a LazyFrame atomically replaces existing targets cleanly."""
    # Arrange
    target = tmp_path / "silver" / "quotes.parquet"
    initial_df = _sample_quotes_df()
    write_parquet_atomic(initial_df, target)

    # Act
    updated_lf = initial_df.lazy().with_columns(
        (pl.col("mid_price") + 0.01).alias("mid_price"),
    )
    write_parquet_atomic(updated_lf, target)

    # Assert
    assert [p.name for p in target.parent.iterdir()] == ["quotes.parquet"]
    loaded = pl.scan_parquet(target).collect()
    assert loaded["mid_price"].to_list() == [0.53, 0.55]
    assert loaded.schema["ts_utc"] == pl.Datetime("ms", "UTC")
