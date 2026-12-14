"""Unit tests for pure Silver Polars transforms and Dagster Silver assets/checks."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from dagster import Definitions, materialize
import polars as pl
import pytest

from pm_platform.collector.poller import KALSHI_BRONZE_SCHEMA, POLYMARKET_BRONZE_SCHEMA
from pm_platform.config import Settings
from pm_platform.connectors.dukascopy import DUKASCOPY_SCHEMA
from pm_platform.connectors.fred import FRED_SCHEMA
from pm_platform.pipeline import assets as pipeline_assets
from pm_platform.pipeline.assets import (
    bronze_prediction_compaction,
    check_silver_ticks_no_null_ts_utc,
    check_silver_ticks_non_empty,
    check_silver_ticks_prices_in_unit_interval,
    silver_prediction_ticks,
)
from pm_platform.pipeline.definitions import defs
from pm_platform.pipeline.transforms import (
    SILVER_DUKASCOPY_SCHEMA,
    SILVER_FRED_SCHEMA,
    SILVER_TICKS_SCHEMA,
    build_silver_dukascopy_bars,
    build_silver_fred_observations,
    build_silver_prediction_ticks,
    compact_bronze_partition,
    load_bronze_partition_lazy,
    validate_silver_ticks_quality,
)
from pm_platform.storage.parquet import write_parquet_atomic


def test_build_silver_prediction_ticks_unifies_dedups_and_sorts() -> None:
    """Verify Bronze Polymarket and Kalshi ticks unify, deduplicate, and sort by ts_utc."""
    # Arrange
    t1 = datetime(2026, 12, 4, 10, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 4, 10, 0, 30, tzinfo=UTC)

    poly_df = pl.DataFrame(
        {
            "ts_utc": [t2, t1, t1],
            "ingested_at_utc": [t2, t1, t1],
            "canonical_id": ["m1", "m1", "m1"],
            "condition_id": ["0x1", "0x1", "0x1"],
            "token_id": ["tok1", "tok1", "tok1"],
            "best_bid": [0.51, 0.48, 0.49],
            "best_ask": [0.53, 0.50, 0.51],
            "mid_price": [0.52, None, 0.50],
            "spread": [0.02, None, 0.02],
            "volume_24h": [1000.0, 900.0, 950.0],
        },
        schema=POLYMARKET_BRONZE_SCHEMA,
    )
    kalshi_df = pl.DataFrame(
        {
            "ts_utc": [t1],
            "ingested_at_utc": [t1],
            "canonical_id": ["m1"],
            "market_ticker": ["KXM1"],
            "event_ticker": ["KXEV1"],
            "best_bid": [0.47],
            "best_ask": [0.51],
            "mid_price": [None],
            "spread": [None],
            "volume_24h": [500.0],
            "open_interest": [1200.0],
        },
        schema=KALSHI_BRONZE_SCHEMA,
    )

    # Act
    silver_df = build_silver_prediction_ticks(poly_df.lazy(), kalshi_df.lazy()).collect()

    # Assert
    assert silver_df.schema == SILVER_TICKS_SCHEMA
    assert silver_df.height == 3
    assert silver_df["ts_utc"].to_list() == [t1, t1, t2]
    assert silver_df["source"].to_list() == ["kalshi", "polymarket", "polymarket"]

    # Recomputed Kalshi mid_price and spread
    kalshi_row = silver_df.row(0, named=True)
    assert kalshi_row["mid_price"] == pytest.approx(0.49)
    assert kalshi_row["spread"] == pytest.approx(0.04)

    # Deduplicated Polymarket t1 kept the last occurrence (0.50)
    poly_t1_row = silver_df.row(1, named=True)
    assert poly_t1_row["mid_price"] == pytest.approx(0.50)


def test_build_silver_prediction_ticks_filters_invalid_prices_and_null_ts() -> None:
    """Verify null timestamps and out-of-range prices outside [0, 1] are filtered out."""
    # Arrange
    t1 = datetime(2026, 12, 4, 11, 0, 0, tzinfo=UTC)
    poly_df = pl.DataFrame(
        {
            "ts_utc": [None, t1, t1, t1],
            "ingested_at_utc": [t1, t1, t1, t1],
            "canonical_id": ["m1", "m1", "m2", "m3"],
            "condition_id": ["0x1", "0x1", "0x2", "0x3"],
            "token_id": ["t1", "t1", "t2", "t3"],
            "best_bid": [0.40, -0.10, 0.50, 0.45],
            "best_ask": [0.50, 0.50, 1.20, 0.55],
            "mid_price": [0.45, 0.20, 0.85, 0.50],
            "spread": [0.10, 0.60, 0.70, 0.10],
            "volume_24h": [10.0, 10.0, 10.0, 10.0],
        },
        schema=POLYMARKET_BRONZE_SCHEMA,
    )

    # Act
    silver_df = build_silver_prediction_ticks(poly_df.lazy(), None).collect()

    # Assert
    assert silver_df.height == 1
    assert silver_df["canonical_id"].to_list() == ["m3"]


def test_build_silver_prediction_ticks_empty_inputs() -> None:
    """Verify empty or missing Bronze sources produce an empty DataFrame with Silver schema."""
    # Arrange & Act
    silver_df = build_silver_prediction_ticks(None, None).collect()

    # Assert
    assert silver_df.is_empty()
    assert silver_df.schema == SILVER_TICKS_SCHEMA


def test_load_bronze_partition_lazy_reads_multiple_parts_and_handles_missing(
    tmp_path: Path,
) -> None:
    """Verify load_bronze_partition_lazy scans all part files and returns None when absent."""
    # Arrange
    bronze_dir = tmp_path / "bronze"
    partition_dir = bronze_dir / "polymarket" / "date=2026-12-04"
    t1 = datetime(2026, 12, 4, 8, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 4, 8, 5, 0, tzinfo=UTC)

    part_1 = pl.DataFrame(
        {
            "ts_utc": [t1],
            "ingested_at_utc": [t1],
            "canonical_id": ["m1"],
            "condition_id": ["0x1"],
            "token_id": ["t1"],
            "best_bid": [0.40],
            "best_ask": [0.42],
            "mid_price": [0.41],
            "spread": [0.02],
            "volume_24h": [100.0],
        },
        schema=POLYMARKET_BRONZE_SCHEMA,
    )
    part_2 = part_1.with_columns(
        pl.lit(t2).cast(pl.Datetime("ms", "UTC")).alias("ts_utc"),
        pl.lit(t2).cast(pl.Datetime("ms", "UTC")).alias("ingested_at_utc"),
    )
    write_parquet_atomic(part_1, partition_dir / "part_080000.parquet")
    write_parquet_atomic(part_2, partition_dir / "part_080500.parquet")

    # Act
    loaded_lf = load_bronze_partition_lazy(bronze_dir, "polymarket", "2026-12-04")
    missing_lf = load_bronze_partition_lazy(bronze_dir, "kalshi", "2026-12-04")

    # Assert
    assert loaded_lf is not None
    assert loaded_lf.collect().height == 2
    assert missing_lf is None


def test_build_silver_dukascopy_bars_aggregates_and_filters_invalid_ticks() -> None:
    """Verify Dukascopy ticks filter inverted quotes and aggregate into 1m UTC bars."""
    # Arrange
    t0 = datetime(2026, 12, 4, 12, 0, 10, tzinfo=UTC)
    t1 = datetime(2026, 12, 4, 12, 0, 45, tzinfo=UTC)
    t_bad = datetime(2026, 12, 4, 12, 0, 50, tzinfo=UTC)
    t2 = datetime(2026, 12, 4, 12, 1, 5, tzinfo=UTC)

    eurusd_df = pl.DataFrame(
        {
            "ts_utc": [t0, t1, t_bad, t2],
            "bid": [1.0500, 1.0510, 1.0600, 1.0520],
            "ask": [1.0502, 1.0514, 1.0550, 1.0524],  # t_bad is inverted (ask < bid)
            "bid_vol": [2.0, 3.0, 10.0, 4.0],
            "ask_vol": [1.0, 2.0, 10.0, 5.0],
        },
        schema=DUKASCOPY_SCHEMA,
    )

    # Act
    bars_df = build_silver_dukascopy_bars({"eurusd": eurusd_df.lazy()}).collect()

    # Assert
    assert bars_df.schema == SILVER_DUKASCOPY_SCHEMA
    assert bars_df.height == 2
    first_bar = bars_df.row(0, named=True)
    assert first_bar["symbol"] == "EURUSD"
    assert first_bar["ts_utc"] == datetime(2026, 12, 4, 12, 0, 0, tzinfo=UTC)
    assert first_bar["bid"] == pytest.approx(1.0510)
    assert first_bar["ask"] == pytest.approx(1.0514)
    assert first_bar["mid_price"] == pytest.approx(1.0512)
    assert first_bar["spread"] == pytest.approx(0.0004)
    assert first_bar["bid_vol"] == pytest.approx(5.0)
    assert first_bar["ask_vol"] == pytest.approx(3.0)
    assert first_bar["tick_count"] == 2


def test_build_silver_fred_observations_cleans_dedups_and_sorts() -> None:
    """Verify FRED observations drop nulls, deduplicate, and sort chronologically."""
    # Arrange
    d1 = datetime(2026, 12, 1, 0, 0, 0, tzinfo=UTC)
    d2 = datetime(2026, 12, 2, 0, 0, 0, tzinfo=UTC)
    d3 = datetime(2026, 12, 3, 0, 0, 0, tzinfo=UTC)

    raw_df = pl.DataFrame(
        {
            "ts_utc": [d3, d1, d2, d1],
            "series_id": ["DGS10", "DGS10", "DGS10", "DGS10"],
            "value": [4.25, 4.10, None, 4.15],
        },
        schema=FRED_SCHEMA,
    )

    # Act
    silver_df = build_silver_fred_observations(raw_df.lazy()).collect()

    # Assert
    assert silver_df.schema == SILVER_FRED_SCHEMA
    assert silver_df["ts_utc"].to_list() == [d1, d3]
    assert silver_df["value"].to_list() == [4.15, 4.25]


def test_validate_silver_ticks_quality_detects_issues() -> None:
    """Verify quality metrics report row counts, null timestamps, and out-of-range prices."""
    # Arrange
    t1 = datetime(2026, 12, 4, 9, 0, 0, tzinfo=UTC)
    dirty_df = pl.DataFrame(
        {
            "ts_utc": [t1, None],
            "canonical_id": ["m1", "m2"],
            "source": ["polymarket", "kalshi"],
            "best_bid": [0.40, 0.50],
            "best_ask": [0.42, 1.05],
            "mid_price": [0.41, 0.77],
            "spread": [0.02, 0.55],
            "volume_24h": [100.0, 200.0],
        },
        schema=SILVER_TICKS_SCHEMA,
    )

    # Act
    metrics = validate_silver_ticks_quality(dirty_df.lazy())

    # Assert
    assert metrics == {
        "row_count": 2,
        "null_ts_count": 1,
        "out_of_range_price_count": 1,
    }


def test_dagster_definitions_loadable_and_silver_ticks_materialize_with_checks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Dagster Definitions load, silver_prediction_ticks materializes, and checks pass."""
    # Arrange
    Definitions.validate_loadable(defs)
    settings = Settings(data_dir=tmp_path / "data", config_dir=Path("config"))
    monkeypatch.setattr(pipeline_assets, "get_settings", lambda: settings)

    partition_date = "2026-12-04"
    t1 = datetime(2026, 12, 4, 14, 0, 0, tzinfo=UTC)
    poly_df = pl.DataFrame(
        {
            "ts_utc": [t1],
            "ingested_at_utc": [t1],
            "canonical_id": ["fed_2027_03_hike_25bps"],
            "condition_id": ["0x1"],
            "token_id": ["yes_1"],
            "best_bid": [0.31],
            "best_ask": [0.33],
            "mid_price": [0.32],
            "spread": [0.02],
            "volume_24h": [5000.0],
        },
        schema=POLYMARKET_BRONZE_SCHEMA,
    )
    write_parquet_atomic(
        poly_df,
        settings.bronze_dir / "polymarket" / f"date={partition_date}" / "part_140000.parquet",
    )

    # Assert: silver_prediction_ticks depends on bronze_prediction_compaction
    assert (
        bronze_prediction_compaction.key
        in silver_prediction_ticks.asset_deps[silver_prediction_ticks.key]
    )

    # Act: materialize Bronze compaction -> Silver ticks together with all three asset checks
    mat_result = materialize(
        [
            bronze_prediction_compaction,
            silver_prediction_ticks,
            check_silver_ticks_non_empty,
            check_silver_ticks_prices_in_unit_interval,
            check_silver_ticks_no_null_ts_utc,
        ],
        partition_key=partition_date,
    )
    assert mat_result.success

    silver_path = settings.silver_dir / "ticks" / f"date={partition_date}" / "data.parquet"
    assert silver_path.is_file()
    loaded = pl.read_parquet(silver_path)
    assert loaded.schema == SILVER_TICKS_SCHEMA
    assert loaded.height == 1

    # Assert: all three partitioned asset checks ran and passed
    evaluations = mat_result.get_asset_check_evaluations()
    assert len(evaluations) == 3
    assert all(ev.passed for ev in evaluations)


def test_compact_bronze_partition_is_idempotent_and_merges_late_parts(tmp_path: Path) -> None:
    """Verify Bronze compaction merges part files, removes them, and handles late parts."""
    # Arrange
    bronze_dir = tmp_path / "bronze"
    partition_date = "2026-12-04"
    partition_dir = bronze_dir / "polymarket" / f"date={partition_date}"

    t1 = datetime(2026, 12, 4, 8, 0, 0, tzinfo=UTC)
    t2 = datetime(2026, 12, 4, 8, 5, 0, tzinfo=UTC)
    t3 = datetime(2026, 12, 4, 8, 10, 0, tzinfo=UTC)

    part_1 = pl.DataFrame(
        {
            "ts_utc": [t2],
            "ingested_at_utc": [t2],
            "canonical_id": ["m1"],
            "condition_id": ["0x1"],
            "token_id": ["t1"],
            "best_bid": [0.42],
            "best_ask": [0.44],
            "mid_price": [0.43],
            "spread": [0.02],
            "volume_24h": [120.0],
        },
        schema=POLYMARKET_BRONZE_SCHEMA,
    )
    part_2 = part_1.with_columns(
        pl.lit(t1).cast(pl.Datetime("ms", "UTC")).alias("ts_utc"),
        pl.lit(t1).cast(pl.Datetime("ms", "UTC")).alias("ingested_at_utc"),
    )
    write_parquet_atomic(part_1, partition_dir / "part_080500.parquet")
    write_parquet_atomic(part_2, partition_dir / "part_080000.parquet")

    # Act: initial compaction
    compacted_path, row_count = compact_bronze_partition(bronze_dir, "polymarket", partition_date)

    # Assert: part_*.parquet removed, compacted.parquet created and sorted
    expected_compacted = partition_dir / "compacted.parquet"
    assert compacted_path == expected_compacted
    assert row_count == 2
    assert [p.name for p in partition_dir.iterdir()] == ["compacted.parquet"]
    compacted_df = pl.read_parquet(expected_compacted)
    assert compacted_df.schema == POLYMARKET_BRONZE_SCHEMA
    assert compacted_df["ts_utc"].to_list() == [t1, t2]

    # Act: idempotent re-run without new parts
    repeat_path, repeat_count = compact_bronze_partition(bronze_dir, "polymarket", partition_date)
    assert repeat_path == compacted_path
    assert repeat_count == 2

    # Act: late part arrives and gets merged into compacted.parquet
    late_part = part_1.with_columns(
        pl.lit(t3).cast(pl.Datetime("ms", "UTC")).alias("ts_utc"),
        pl.lit(t3).cast(pl.Datetime("ms", "UTC")).alias("ingested_at_utc"),
    )
    write_parquet_atomic(late_part, partition_dir / "part_081000.parquet")
    merged_path, merged_count = compact_bronze_partition(bronze_dir, "polymarket", partition_date)

    # Assert: all 3 rows present and late part removed
    assert merged_path == expected_compacted
    assert merged_count == 3
    assert [p.name for p in partition_dir.iterdir()] == ["compacted.parquet"]
    assert pl.read_parquet(expected_compacted)["ts_utc"].to_list() == [t1, t2, t3]


def test_bronze_prediction_compaction_asset_materializes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify bronze_prediction_compaction Dagster asset compacts a daily partition."""
    # Arrange
    settings = Settings(data_dir=tmp_path / "data", config_dir=Path("config"))
    monkeypatch.setattr(pipeline_assets, "get_settings", lambda: settings)
    partition_date = "2026-12-04"
    t1 = datetime(2026, 12, 4, 14, 0, 0, tzinfo=UTC)
    poly_df = pl.DataFrame(
        {
            "ts_utc": [t1],
            "ingested_at_utc": [t1],
            "canonical_id": ["fed_2027_03_hike_25bps"],
            "condition_id": ["0x1"],
            "token_id": ["yes_1"],
            "best_bid": [0.31],
            "best_ask": [0.33],
            "mid_price": [0.32],
            "spread": [0.02],
            "volume_24h": [5000.0],
        },
        schema=POLYMARKET_BRONZE_SCHEMA,
    )
    write_parquet_atomic(
        poly_df,
        settings.bronze_dir / "polymarket" / f"date={partition_date}" / "part_140000.parquet",
    )

    # Act
    result = materialize([bronze_prediction_compaction], partition_key=partition_date)

    # Assert
    assert result.success
    compacted = settings.bronze_dir / "polymarket" / f"date={partition_date}" / "compacted.parquet"
    assert compacted.is_file()
    assert pl.read_parquet(compacted).height == 1
