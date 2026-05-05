"""Process entry point.

Boots the asyncio loop and orchestrates:

* RawWriter (NDJSON output)
* KalshiCollector  — only if KALSHI_KEY_ID + KALSHI_PRIVATE_KEY_PATH are set
* BinanceCollector — always (no auth)
* DeribitCollector — always (no auth)
* HealthMonitor    — freshness + disk + raw-dir size
* CompactorTask    — daily 02:00 UTC NDJSON -> Parquet -> R2 upload

SIGINT / SIGTERM trigger an orderly shutdown.
"""
from __future__ import annotations

import asyncio
import os
import signal
from typing import Any

from dotenv import load_dotenv

from src import config
from src.collectors.binance import BinanceCollector
from src.collectors.deribit import DeribitCollector
from src.collectors.kalshi import KalshiCollector
from src.logging_setup import configure as configure_logging
from src.logging_setup import get_logger
from src.monitoring.healthcheck import HealthMonitor
from src.storage.compactor import run_daily_at_02_utc
from src.storage.raw_writer import RawWriter


async def _run() -> None:
    log = get_logger("main")
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)

    writer = RawWriter()
    await writer.start()

    collectors: list[Any] = []
    binance = BinanceCollector(writer)
    deribit = DeribitCollector(writer)
    collectors.extend([binance, deribit])

    if os.environ.get("KALSHI_KEY_ID") and os.environ.get("KALSHI_PRIVATE_KEY_PATH"):
        kalshi = KalshiCollector(writer)
        collectors.append(kalshi)
    else:
        log.warning(
            "kalshi_disabled",
            reason="KALSHI_KEY_ID / KALSHI_PRIVATE_KEY_PATH not set in .env",
        )

    health = HealthMonitor(writer)
    compactor_task = asyncio.create_task(
        run_daily_at_02_utc(stop), name="compactor.daily"
    )

    log.info(
        "boot",
        pid=os.getpid(),
        collectors=[c.__class__.__name__ for c in collectors],
    )

    started: list[Any] = []
    try:
        for c in collectors:
            await c.start()
            started.append(c)
        await health.start()

        await stop.wait()
    finally:
        log.info("shutting_down")
        # Stop in reverse order: monitor first so it doesn't alarm during
        # collector shutdown.
        try:
            await health.stop()
        except Exception:
            log.exception("health_stop_failed")
        for c in reversed(started):
            try:
                await c.stop()
            except Exception:
                log.exception(
                    "collector_stop_failed", collector=c.__class__.__name__
                )
        compactor_task.cancel()
        try:
            await compactor_task
        except (asyncio.CancelledError, Exception):
            pass
        try:
            await writer.stop()
        except Exception:
            log.exception("writer_stop_failed")
        log.info("shutdown_complete")


def main() -> None:
    load_dotenv(dotenv_path=config.ROOT / ".env")
    configure_logging(level=os.environ.get("LOG_LEVEL", "INFO"))
    asyncio.run(_run())


if __name__ == "__main__":
    main()
