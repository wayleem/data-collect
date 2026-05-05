"""Streaming NDJSON writer used by every collector.

One JSON object per line. Files live at:

    data/raw/{source}/{stream}/{YYYY-MM-DD}.ndjson

Each line is wrapped with framing fields the compactor will strip:

    recv_ts_us  microsecond UTC clock at the moment the writer accepted it
    recv_ts     ISO-8601 form of recv_ts_us (redundant, kept for grep-ability)
    source      "kalshi" | "binance" | "deribit"
    stream      e.g. "orderbook_delta", "trade", "depth20"
    contract    ticker / instrument symbol, or None for unscoped streams
    event_type  free-form sub-type ("snapshot", "resync", "delta", "trade", …)
    exchange_ts_ms  exchange-provided timestamp if known
    seq         exchange sequence number if known
    hash        sha256 of canonical JSON of `msg`, used for downstream dedup
    msg         the original exchange payload, untouched

Design points
-------------
* Writes are synchronous. Each line is small (~hundreds of bytes); Python's
  buffered text I/O absorbs them in microseconds, the page cache absorbs the
  flush.
* A background asyncio task flushes all open handles every second so a crash
  loses at most ~1s of data.
* On UTC date change, a write to a stale handle triggers rollover: stale
  handle is flushed/closed, new day's file is opened.
* ENOSPC and other OSError are caught — the event is dropped (counted) and
  the writer keeps running. The collector never crashes.
* The writer is reentrant from a single asyncio loop. Multiple collectors
  can share one instance. (Not thread-safe; we don't use threads for I/O.)
"""
from __future__ import annotations

import asyncio
import errno
import hashlib
import json
import os
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import IO, Any

from src import config
from src.logging_setup import get_logger

log = get_logger("raw_writer")

# Default flush interval; collectors can override via constructor.
_FLUSH_INTERVAL_S: float = 1.0


def _utc_today() -> date:
    return datetime.now(timezone.utc).date()


def _canonical_hash(payload: Any) -> str:
    """Stable hash of an exchange message for downstream dedup."""
    try:
        ser = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    except (TypeError, ValueError):
        # Last-ditch fallback: hash repr() so the writer never crashes on a
        # weird payload. Still produces a deterministic value for identical
        # inputs from the same Python process.
        ser = repr(payload)
    return hashlib.sha256(ser.encode("utf-8")).hexdigest()


class RawWriter:
    """NDJSON writer with daily rotation per (source, stream)."""

    def __init__(
        self,
        root: Path | None = None,
        *,
        flush_interval_s: float = _FLUSH_INTERVAL_S,
    ) -> None:
        self._root: Path = (root or config.RAW_DIR).resolve()
        self._flush_interval_s: float = flush_interval_s

        # (source, stream) -> open file handle
        self._handles: dict[tuple[str, str], IO[str]] = {}
        # (source, stream) -> date this handle is for
        self._handle_dates: dict[tuple[str, str], date] = {}

        # Counters (reset never; consumers diff over time)
        self._written: int = 0
        self._bytes: int = 0
        self._dropped_diskfull: int = 0
        self._dropped_other: int = 0
        # last_write_ts per (source, stream) — used by the health monitor
        self._last_write_us: dict[tuple[str, str], int] = {}

        self._flush_task: asyncio.Task[None] | None = None
        self._stopping: bool = False

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Spawn the background flush task. Idempotent."""
        if self._flush_task is None or self._flush_task.done():
            self._stopping = False
            self._flush_task = asyncio.create_task(
                self._flush_loop(), name="raw_writer_flush"
            )
            log.info("raw_writer_started", root=str(self._root))

    async def stop(self) -> None:
        """Stop the flush loop and close all open handles."""
        self._stopping = True
        if self._flush_task is not None:
            self._flush_task.cancel()
            try:
                await self._flush_task
            except (asyncio.CancelledError, Exception):
                pass
            self._flush_task = None
        self.close()
        log.info("raw_writer_stopped", **self.stats())

    def close(self) -> None:
        for key, handle in list(self._handles.items()):
            try:
                handle.flush()
                handle.close()
            except OSError as e:
                log.warning("raw_writer_close_error", key=list(key), error=repr(e))
        self._handles.clear()
        self._handle_dates.clear()

    # ------------------------------------------------------------------
    # Writes
    # ------------------------------------------------------------------

    def write(
        self,
        source: str,
        stream: str,
        msg: Any,
        *,
        contract: str | None = None,
        event_type: str | None = None,
        exchange_ts_ms: int | None = None,
        seq: int | None = None,
        recv_ts_us: int | None = None,
    ) -> bool:
        """Append one event to the appropriate NDJSON file.

        Returns True if persisted, False if dropped (logged and counted).
        Never raises.
        """
        if recv_ts_us is None:
            recv_ts_us = time.time_ns() // 1000

        recv_ts_iso = (
            datetime.fromtimestamp(recv_ts_us / 1_000_000, tz=timezone.utc)
            .isoformat(timespec="microseconds")
            .replace("+00:00", "Z")
        )

        record: dict[str, Any] = {
            "recv_ts_us": recv_ts_us,
            "recv_ts": recv_ts_iso,
            "source": source,
            "stream": stream,
            "contract": contract,
            "event_type": event_type,
            "exchange_ts_ms": exchange_ts_ms,
            "seq": seq,
            "hash": _canonical_hash(msg),
            "msg": msg,
        }

        try:
            line = json.dumps(record, separators=(",", ":"), default=str) + "\n"
        except (TypeError, ValueError) as e:
            self._dropped_other += 1
            log.error(
                "raw_writer_serialize_failed",
                source=source,
                stream=stream,
                contract=contract,
                error=repr(e),
            )
            return False

        try:
            handle = self._get_handle(source, stream)
        except OSError as e:
            self._classify_drop(e, source, stream, "open")
            return False

        try:
            handle.write(line)
        except OSError as e:
            self._classify_drop(e, source, stream, "write")
            # Try to close the bad handle so a subsequent write reopens it.
            try:
                handle.close()
            except OSError:
                pass
            self._handles.pop((source, stream), None)
            self._handle_dates.pop((source, stream), None)
            return False

        encoded = line.encode("utf-8", errors="replace")
        self._written += 1
        self._bytes += len(encoded)
        self._last_write_us[(source, stream)] = recv_ts_us
        return True

    # ------------------------------------------------------------------
    # Stats / introspection
    # ------------------------------------------------------------------

    def stats(self) -> dict[str, Any]:
        return {
            "written": self._written,
            "bytes": self._bytes,
            "dropped_diskfull": self._dropped_diskfull,
            "dropped_other": self._dropped_other,
            "open_handles": len(self._handles),
        }

    def last_write_us(self, source: str, stream: str) -> int | None:
        return self._last_write_us.get((source, stream))

    def all_streams(self) -> list[tuple[str, str]]:
        return list(self._last_write_us.keys())

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _get_handle(self, source: str, stream: str) -> IO[str]:
        key = (source, stream)
        today = _utc_today()
        existing = self._handles.get(key)
        if existing is not None and self._handle_dates.get(key) == today:
            return existing

        # Rollover or first-open.
        if existing is not None:
            try:
                existing.flush()
                existing.close()
            except OSError as e:
                log.warning("raw_writer_rollover_close_error", key=list(key), error=repr(e))
            log.info("raw_writer_rollover", source=source, stream=stream,
                     to=str(today))

        path = self._path_for(source, stream, today)
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        # Append mode so reopens during the same UTC day continue the file.
        f = path.open("a", encoding="utf-8", buffering=8192)
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
        self._handles[key] = f
        self._handle_dates[key] = today
        return f

    def _path_for(self, source: str, stream: str, day: date) -> Path:
        return self._root / source / stream / f"{day.isoformat()}.ndjson"

    def _classify_drop(self, e: OSError, source: str, stream: str, op: str) -> None:
        if e.errno in (errno.ENOSPC, errno.EDQUOT):
            self._dropped_diskfull += 1
            log.error(
                "raw_writer_drop_diskfull",
                source=source,
                stream=stream,
                op=op,
                error=repr(e),
                total_dropped=self._dropped_diskfull,
            )
        else:
            self._dropped_other += 1
            log.error(
                "raw_writer_drop_oserror",
                source=source,
                stream=stream,
                op=op,
                error=repr(e),
                total_dropped=self._dropped_other,
            )

    async def _flush_loop(self) -> None:
        while not self._stopping:
            try:
                await asyncio.sleep(self._flush_interval_s)
            except asyncio.CancelledError:
                break
            self._flush_open_handles()

    def _flush_open_handles(self) -> None:
        for key, handle in list(self._handles.items()):
            try:
                handle.flush()
            except OSError as e:
                # Failure to flush typically indicates the disk filled up
                # mid-flight. Treat the next write as ENOSPC.
                self._classify_drop(e, key[0], key[1], "flush")
