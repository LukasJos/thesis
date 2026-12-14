"""Pure Polars LazyFrame transformations for the Silver data layer."""

from __future__ import annotations

from pathlib import Path

import polars as pl

from pm_platform.storage.parquet import write_parquet_atomic

SILVER_TICKS_SCHEMA: dict[str, pl.DataType] = {
    "ts_utc": pl.Datetime("ms", "UTC"),
    "canonical_id": pl.String(),
    "source": pl.String(),
    "best_bid": pl.Float64(),
    "best_ask": pl.Float64(),
    "mid_price": pl.Float64(),
    "spread": pl.Float64(),
    "volume_24h": pl.Float64(),
}

SILVER_DUKASCOPY_SCHEMA: dict[str, pl.DataType] = {
    "ts_utc": pl.Datetime("ms", "UTC"),
    "symbol": pl.String(),
    "bid": pl.Float64(),
    "ask": pl.Float64(),
    "mid_price": pl.Float64(),
    "spread": pl.Float64(),
    "bid_vol": pl.Float64(),
    "ask_vol": pl.Float64(),
    "tick_count": pl.UInt32(),
}

SILVER_FRED_SCHEMA: dict[str, pl.DataType] = {
    "ts_utc": pl.Datetime("ms", "UTC"),
    "series_id": pl.String(),
    "value": pl.Float64(),
}


def load_bronze_partition_lazy(
    bronze_dir: Path,
    source: str,
    partition_date: str,
) -> pl.LazyFrame | None:
    """Scan all Bronze Parquet files for one source and UTC date partition."""
    partition_dir = bronze_dir / source / f"date={partition_date}"
    if not partition_dir.is_dir():
        return None

    parquet_files = sorted(partition_dir.glob("*.parquet"))
    if not parquet_files:
        return None

    return pl.scan_parquet(parquet_files)


def normalize_bronze_source_ticks(raw_lf: pl.LazyFrame, source: str) -> pl.LazyFrame:
    """Project, cast, recompute missing mid/spread, and validate one Bronze tick source."""
    projected_lf = raw_lf.select(
        pl.col("ts_utc").cast(pl.Datetime("ms", "UTC")),
        pl.col("canonical_id").cast(pl.String),
        pl.lit(source).cast(pl.String).alias("source"),
        pl.col("best_bid").cast(pl.Float64),
        pl.col("best_ask").cast(pl.Float64),
        pl.col("mid_price").cast(pl.Float64),
        pl.col("spread").cast(pl.Float64),
        pl.col("volume_24h").cast(pl.Float64),
    )

    # Backfill mid_price and spread from best_bid/best_ask when missing in raw rows
    recomputed_lf = projected_lf.with_columns(
        pl.when(pl.col("mid_price").is_null())
        .then((pl.col("best_bid") + pl.col("best_ask")) / 2.0)
        .otherwise(pl.col("mid_price"))
        .alias("mid_price"),
        pl.when(pl.col("spread").is_null())
        .then(pl.col("best_ask") - pl.col("best_bid"))
        .otherwise(pl.col("spread"))
        .alias("spread"),
    )

    # Drop rows with missing timestamp, ID, or prices outside [0, 1]
    valid_lf = recomputed_lf.filter(
        pl.col("ts_utc").is_not_null(),
        pl.col("canonical_id").is_not_null(),
        pl.col("mid_price").is_not_null(),
        pl.col("mid_price").is_between(0.0, 1.0, closed="both"),
        pl.col("best_bid").is_null() | pl.col("best_bid").is_between(0.0, 1.0, closed="both"),
        pl.col("best_ask").is_null() | pl.col("best_ask").is_between(0.0, 1.0, closed="both"),
    )

    return valid_lf.select(list(SILVER_TICKS_SCHEMA.keys()))


def build_silver_prediction_ticks(
    polymarket_lf: pl.LazyFrame | None,
    kalshi_lf: pl.LazyFrame | None,
) -> pl.LazyFrame:
    """Unify, deduplicate, and sort Polymarket and Kalshi Bronze ticks into Silver schema."""
    normalized_frames: list[pl.LazyFrame] = []
    if polymarket_lf is not None:
        normalized_frames.append(normalize_bronze_source_ticks(polymarket_lf, "polymarket"))
    if kalshi_lf is not None:
        normalized_frames.append(normalize_bronze_source_ticks(kalshi_lf, "kalshi"))

    if not normalized_frames:
        return pl.LazyFrame(schema=SILVER_TICKS_SCHEMA)

    combined_lf = pl.concat(normalized_frames, how="vertical")

    # Deduplicate ticks with the same timestamp, market, and source (keep latest)
    deduped_lf = combined_lf.unique(
        subset=["ts_utc", "canonical_id", "source"],
        keep="last",
    )

    # Sort by UTC timestamp for range queries and asof joins in the Gold layer
    sorted_lf = deduped_lf.sort(["ts_utc", "canonical_id", "source"])
    return sorted_lf


def build_silver_dukascopy_bars(
    raw_ticks_by_symbol: dict[str, pl.LazyFrame],
    *,
    bar_interval: str = "1m",
) -> pl.LazyFrame:
    """Clean raw Dukascopy ticks and aggregate them into UTC bars per symbol."""
    if not raw_ticks_by_symbol:
        return pl.LazyFrame(schema=SILVER_DUKASCOPY_SCHEMA)

    symbol_bars: list[pl.LazyFrame] = []
    for symbol, raw_lf in sorted(raw_ticks_by_symbol.items()):
        upper_symbol = symbol.upper()

        typed_lf = raw_lf.select(
            pl.col("ts_utc").cast(pl.Datetime("ms", "UTC")),
            pl.lit(upper_symbol).cast(pl.String).alias("symbol"),
            pl.col("bid").cast(pl.Float64),
            pl.col("ask").cast(pl.Float64),
            pl.col("bid_vol").cast(pl.Float64),
            pl.col("ask_vol").cast(pl.Float64),
        )

        # Filter invalid and inverted quotes (ask < bid or non-positive price)
        valid_lf = typed_lf.filter(
            pl.col("ts_utc").is_not_null(),
            pl.col("bid").is_not_null(),
            pl.col("ask").is_not_null(),
            pl.col("bid") > 0.0,
            pl.col("ask") > 0.0,
            pl.col("ask") >= pl.col("bid"),
        )

        # group_by_dynamic requires a sorted timestamp column
        sorted_lf = valid_lf.unique(
            subset=["symbol", "ts_utc", "bid", "ask"],
            keep="last",
        ).sort(["symbol", "ts_utc"])

        # Aggregate ticks into regular UTC bars (last bid/ask in window and summed volumes)
        bars_lf = sorted_lf.group_by_dynamic(
            "ts_utc",
            every=bar_interval,
            group_by="symbol",
        ).agg(
            pl.col("bid").last().alias("bid"),
            pl.col("ask").last().alias("ask"),
            pl.col("bid_vol").sum().alias("bid_vol"),
            pl.col("ask_vol").sum().alias("ask_vol"),
            pl.len().cast(pl.UInt32).alias("tick_count"),
        )

        enriched_lf = bars_lf.with_columns(
            ((pl.col("bid") + pl.col("ask")) / 2.0).alias("mid_price"),
            (pl.col("ask") - pl.col("bid")).alias("spread"),
        ).select(list(SILVER_DUKASCOPY_SCHEMA.keys()))

        symbol_bars.append(enriched_lf)

    combined_bars_lf = pl.concat(symbol_bars, how="vertical")
    return combined_bars_lf.sort(["ts_utc", "symbol"])


def build_silver_fred_observations(raw_lf: pl.LazyFrame) -> pl.LazyFrame:
    """Clean, deduplicate, and sort FRED macroeconomic observations."""
    typed_lf = raw_lf.select(
        pl.col("ts_utc").cast(pl.Datetime("ms", "UTC")),
        pl.col("series_id").cast(pl.String),
        pl.col("value").cast(pl.Float64),
    )

    # Drop missing observations (connector maps FRED '.' to null)
    valid_lf = typed_lf.filter(
        pl.col("ts_utc").is_not_null(),
        pl.col("series_id").is_not_null(),
        pl.col("value").is_not_null(),
    )

    deduped_lf = valid_lf.unique(
        subset=["series_id", "ts_utc"],
        keep="last",
    ).sort(["series_id", "ts_utc"])

    return deduped_lf


def validate_silver_ticks_quality(ticks_lf: pl.LazyFrame) -> dict[str, int]:
    """Compute row count, null timestamp count, and out-of-range price count."""
    invalid_mid_expr = pl.col("mid_price").is_null() | ~pl.col("mid_price").is_between(
        0.0, 1.0, closed="both"
    )
    invalid_bid_expr = pl.col("best_bid").is_not_null() & ~pl.col("best_bid").is_between(
        0.0, 1.0, closed="both"
    )
    invalid_ask_expr = pl.col("best_ask").is_not_null() & ~pl.col("best_ask").is_between(
        0.0, 1.0, closed="both"
    )
    out_of_range_price_expr = invalid_mid_expr | invalid_bid_expr | invalid_ask_expr

    metrics_df = ticks_lf.select(
        pl.len().cast(pl.Int64).alias("row_count"),
        pl.col("ts_utc").is_null().sum().cast(pl.Int64).alias("null_ts_count"),
        out_of_range_price_expr.sum().cast(pl.Int64).alias("out_of_range_price_count"),
    ).collect()

    row = metrics_df.row(0, named=True)
    return {
        "row_count": int(row["row_count"]),
        "null_ts_count": int(row["null_ts_count"]),
        "out_of_range_price_count": int(row["out_of_range_price_count"]),
    }


def compact_bronze_partition(
    bronze_dir: Path,
    source: str,
    partition_date: str,
) -> tuple[Path | None, int]:
    """Compact small Bronze part_*.parquet files into a single compacted.parquet file."""
    partition_dir = bronze_dir / source / f"date={partition_date}"
    if not partition_dir.is_dir():
        return None, 0

    part_files = sorted(partition_dir.glob("part_*.parquet"))
    compacted_path = partition_dir / "compacted.parquet"

    if not part_files:
        # Idempotent return if the partition was already compacted with no new part_* files
        if compacted_path.is_file():
            existing_rows = int(pl.scan_parquet(compacted_path).select(pl.len()).collect().item())
            return compacted_path, existing_rows
        return None, 0

    input_files = ([compacted_path] if compacted_path.is_file() else []) + part_files
    combined_lf = pl.scan_parquet(input_files)
    if "ts_utc" in combined_lf.collect_schema().names():
        combined_lf = combined_lf.sort("ts_utc")

    # Materialize into memory before atomically replacing compacted.parquet to avoid
    # open file handle collisions during os.replace() on Windows
    compacted_df = combined_lf.collect()
    write_parquet_atomic(compacted_df, compacted_path)

    # Remove original part files only after the atomic write succeeds
    for part_file in part_files:
        part_file.unlink(missing_ok=True)

    return compacted_path, compacted_df.height
