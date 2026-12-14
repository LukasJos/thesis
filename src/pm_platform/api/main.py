"""FastAPI application entrypoint."""

from __future__ import annotations

from fastapi import FastAPI

from pm_platform import __version__
from pm_platform.config import get_settings

app = FastAPI(
    title="Prediction Markets Analytical Platform",
    version=__version__,
    # Disable native OTLP telemetry to avoid the opentelemetry._logs.get_logger
    # signature mismatch between fastapi 0.165 and opentelemetry-api 1.46.
    telemetry={"tracing": False, "metrics": False, "logs": False},
)


@app.get("/health")
def healthcheck() -> dict[str, str]:
    """Return service liveness metadata."""
    settings = get_settings()
    return {
        "status": "ok",
        "version": __version__,
        "env": settings.app_env,
    }
