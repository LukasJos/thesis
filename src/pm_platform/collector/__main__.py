"""Module entrypoint for running the 24/7 collector via ``python -m pm_platform.collector``."""

from __future__ import annotations

import asyncio
import logging

from pm_platform.collector.poller import run_poller
from pm_platform.config import get_settings

logger = logging.getLogger(__name__)


def main() -> None:
    """CLI entrypoint for the async REST collector service."""
    settings = get_settings()
    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s - %(message)s",
    )
    try:
        asyncio.run(run_poller(settings))
    except KeyboardInterrupt:
        logger.info("Collector stopped via KeyboardInterrupt.")


if __name__ == "__main__":
    main()
