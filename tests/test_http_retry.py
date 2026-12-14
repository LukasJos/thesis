"""Unit tests for the shared async HTTP retry helper."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
import logging

import httpx
import pytest

from pm_platform.connectors import http_retry
from pm_platform.connectors.http_retry import _compute_retry_delay


def test_compute_retry_delay_numeric_retry_after() -> None:
    """Verify numeric Retry-After header is honored directly."""
    # Arrange
    response = httpx.Response(429, headers={"Retry-After": "12.5"})

    # Act
    delay_sec = _compute_retry_delay(attempt=0, base_delay_sec=1.0, response=response)

    # Assert
    assert delay_sec == 12.5


def test_compute_retry_delay_http_date_retry_after() -> None:
    """Verify RFC 7231 HTTP-date Retry-After header computes positive wait seconds."""
    # Arrange
    target_dt = datetime.now(tz=UTC) + timedelta(seconds=10)
    http_date = format_datetime(target_dt, usegmt=True)
    response = httpx.Response(429, headers={"Retry-After": http_date})

    # Act
    delay_sec = _compute_retry_delay(attempt=0, base_delay_sec=1.0, response=response)

    # Assert
    assert 7.0 <= delay_sec <= 11.0


def test_compute_retry_delay_invalid_retry_after_logs_warning_and_uses_backoff(
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify unparseable Retry-After logs a warning and falls back to exponential backoff."""
    # Arrange
    response = httpx.Response(429, headers={"Retry-After": "not-a-valid-header"})
    monkeypatch.setattr(http_retry.logger, "disabled", False)
    caplog.set_level(logging.WARNING, logger="pm_platform.connectors.http_retry")

    # Act
    delay_sec = _compute_retry_delay(attempt=1, base_delay_sec=1.0, response=response)

    # Assert
    assert 2.0 <= delay_sec <= 2.5
    assert "Retry-After" in caplog.text
