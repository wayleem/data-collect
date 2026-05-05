"""Smoke test for src.storage.raw_writer.

Writes a few synthetic events through RawWriter, then reads back the file to
confirm:
  * structure is valid NDJSON (one JSON object per line)
  * framing fields are present and correctly typed
  * the dedup hash is stable for identical payloads
  * rollover machinery picks the right path
  * disk-full handling drops gracefully (simulated by patching write())

Run as the service user from /opt/datacollect:
    uv run python scripts/test_raw_writer.py
"""
from __future__ import annotations

import asyncio
import errno
import json
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.logging_setup import configure as configure_logging
from src.storage.raw_writer import RawWriter, _canonical_hash


async def _amain() -> int:
    configure_logging(level="WARNING")
    failures: list[str] = []

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        w = RawWriter(root=root, flush_interval_s=0.05)
        await w.start()

        # 1) Write three events to two streams.
        ok = w.write(
            "kalshi",
            "trade",
            {"price": 100, "size": 5, "side": "yes"},
            contract="KXBTCD-26MAY04-B100000",
            event_type="trade",
            exchange_ts_ms=1_700_000_000_000,
            seq=1,
        )
        assert ok, "write returned False"
        w.write(
            "kalshi",
            "trade",
            {"price": 101, "size": 1, "side": "no"},
            contract="KXBTCD-26MAY04-B100000",
            event_type="trade",
        )
        w.write(
            "binance",
            "depth20",
            {"bids": [[100, 1]], "asks": [[101, 1]]},
            contract="btcusdt",
            event_type="snapshot",
        )

        # 2) Hash stability: identical payloads -> identical hashes.
        h1 = _canonical_hash({"a": 1, "b": [2, 3]})
        h2 = _canonical_hash({"b": [2, 3], "a": 1})
        if h1 != h2:
            failures.append("hash should be stable across key order")

        # 3) Force flush & wait a moment for the loop to run.
        await asyncio.sleep(0.15)

        # 4) Verify file structure.
        today = datetime.now(timezone.utc).date().isoformat()
        kalshi_trade = root / "kalshi" / "trade" / f"{today}.ndjson"
        binance_depth = root / "binance" / "depth20" / f"{today}.ndjson"
        if not kalshi_trade.exists():
            failures.append(f"missing {kalshi_trade}")
        if not binance_depth.exists():
            failures.append(f"missing {binance_depth}")

        if kalshi_trade.exists():
            lines = kalshi_trade.read_text().splitlines()
            if len(lines) != 2:
                failures.append(f"kalshi/trade should have 2 lines, has {len(lines)}")
            for i, line in enumerate(lines):
                rec = json.loads(line)
                for k in ("recv_ts_us", "recv_ts", "source", "stream",
                          "contract", "hash", "msg"):
                    if k not in rec:
                        failures.append(f"line {i} missing field {k}")
                if rec["source"] != "kalshi":
                    failures.append(f"line {i} wrong source")
                if rec["stream"] != "trade":
                    failures.append(f"line {i} wrong stream")
                if not isinstance(rec["recv_ts_us"], int):
                    failures.append(f"line {i} recv_ts_us not int")
                if not isinstance(rec["hash"], str) or len(rec["hash"]) != 64:
                    failures.append(f"line {i} hash not sha256 hex")

        # 5) File mode should be 0600.
        mode = oct(os.stat(kalshi_trade).st_mode & 0o777)
        if mode != "0o600":
            failures.append(f"kalshi/trade mode is {mode}, expected 0o600")

        # 6) Disk-full simulation: patch the file's write to raise ENOSPC.
        class _FakeFullHandle:
            def write(self, _: str) -> int:
                raise OSError(errno.ENOSPC, "No space left on device")

            def flush(self) -> None: pass
            def close(self) -> None: pass

        w._handles[("kalshi", "trade")] = _FakeFullHandle()  # type: ignore[assignment]
        before = w.stats()["dropped_diskfull"]
        ok = w.write("kalshi", "trade", {"x": 1})
        after = w.stats()["dropped_diskfull"]
        if ok:
            failures.append("write should return False when ENOSPC")
        if after != before + 1:
            failures.append(f"dropped_diskfull should increment (was {before}, now {after})")

        # 7) Subsequent write should reopen and succeed.
        ok = w.write("kalshi", "trade", {"recovered": True})
        if not ok:
            failures.append("writer should recover after closing bad handle")

        await w.stop()

        stats = w.stats()
        print("stats:", json.dumps(stats, indent=2))

    if failures:
        print("FAIL:")
        for f in failures:
            print(f"  - {f}")
        return 1
    print("OK — RawWriter smoke test passed.")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(_amain()))
