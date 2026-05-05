"""Run the Binance collector for a few seconds against /tmp.

Usage: uv run python scripts/run_binance_briefly.py [seconds]
"""
from __future__ import annotations

import asyncio
import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.collectors.binance import BinanceCollector
from src.logging_setup import configure as configure_logging
from src.storage.raw_writer import RawWriter


async def main() -> int:
    duration = float(sys.argv[1]) if len(sys.argv) > 1 else 8.0
    configure_logging(level="INFO")

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        writer = RawWriter(root=root, flush_interval_s=0.5)
        await writer.start()
        col = BinanceCollector(writer, symbols=["btcusdt", "ethusdt", "solusdt"], snapshot_interval_s=300)
        await col.start()

        await asyncio.sleep(duration)

        await col.stop()
        await writer.stop()

        # Inventory what got written.
        print("\n--- raw files ---")
        files = sorted(root.rglob("*.ndjson"))
        for f in files:
            n_lines = sum(1 for _ in f.open())
            size = f.stat().st_size
            print(f"  {f.relative_to(root)}  lines={n_lines}  bytes={size}")
            with f.open() as fh:
                first = fh.readline()
            sample = json.loads(first) if first else {}
            print(f"    first: stream={sample.get('stream')} contract={sample.get('contract')} "
                  f"event_type={sample.get('event_type')} hash={sample.get('hash', '')[:12]}")
        print(f"\nstats: {writer.stats()}")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
