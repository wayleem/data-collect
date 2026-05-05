"""Run Binance and Deribit collectors against /opt/datacollect/data/raw briefly,
so the compactor has real data to chew on. Skip Kalshi (still needs creds).
"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src import config
from src.collectors.binance import BinanceCollector
from src.collectors.deribit import DeribitCollector
from src.logging_setup import configure as configure_logging
from src.storage.raw_writer import RawWriter


async def main() -> int:
    duration = float(sys.argv[1]) if len(sys.argv) > 1 else 12.0
    configure_logging(level="INFO")

    writer = RawWriter(root=config.RAW_DIR, flush_interval_s=1.0)
    await writer.start()

    binance = BinanceCollector(writer, snapshot_interval_s=999_999)
    deribit = DeribitCollector(writer, long_poll_interval_s=999_999)
    await binance.start()
    await deribit.start()

    await asyncio.sleep(duration)

    await binance.stop()
    await deribit.stop()
    await writer.stop()
    print(writer.stats())
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
