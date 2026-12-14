"""Atomic ZSTD-compressed Apache Parquet read/write helpers."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Literal
from uuid import uuid4

import polars as pl

ParquetCompression = Literal["lz4", "uncompressed", "snappy", "gzip", "brotli", "zstd"]


def write_parquet_atomic(
    data: pl.DataFrame | pl.LazyFrame,
    target_path: Path,
    *,
    compression: ParquetCompression = "zstd",
    compression_level: int | None = 3,
) -> Path:
    """Write a Polars DataFrame or LazyFrame to Parquet atomically.

    The data is first written to a unique temporary file in ``target_path.parent``
    and then promoted via ``os.replace`` so readers never observe partially
    written Parquet files on Windows or Linux.
    """
    # Create the temp file in the same directory (same filesystem) so os.replace() is atomic
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_name(f".{target_path.name}.{uuid4().hex}.tmp")

    try:
        if isinstance(data, pl.LazyFrame):
            data.sink_parquet(
                tmp_path,
                compression=compression,
                compression_level=compression_level,
            )
        else:
            data.write_parquet(
                tmp_path,
                compression=compression,
                compression_level=compression_level,
            )
        os.replace(tmp_path, target_path)
    except Exception:
        # Clean up orphaned temporary file on write failure
        tmp_path.unlink(missing_ok=True)
        raise

    return target_path
