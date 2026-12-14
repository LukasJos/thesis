"""Backward-compatible runner wrapper for container and CLI entrypoints."""

from __future__ import annotations

from pm_platform.collector.__main__ import main
from pm_platform.collector.poller import run_poller
from pm_platform.config import Settings


async def run_collector(settings: Settings) -> None:
    """Run the periodic polling loop until cancelled by a termination signal."""
    await run_poller(settings)


if __name__ == "__main__":
    main()
