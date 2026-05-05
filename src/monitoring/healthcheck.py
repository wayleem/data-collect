"""Background health and metrics tasks.

Two loops run independently:

* ``_check_loop`` (60 s default): inspects per-stream freshness, free disk,
  and raw-log directory size. Each violation emits a JSON alert to
  ``logs/alerts.log`` and to stderr.

* ``_metrics_loop`` (300 s default): logs per-stream event counts and
  bytes-written deltas, writer-level totals, disk free, and raw dir size.

Alerts are intentionally written via a separate ``alerts`` logger that
writes to ``logs/alerts.log`` *in addition to* stderr — so a downstream
monitoring agent can tail just one file.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import shutil
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from src import config
from src.logging_setup import get_logger
from src.storage.raw_writer import RawWriter

log = get_logger("health")


_GB = 1024**3

# Streams that update infrequently or only on demand — excluded from
# staleness alerts (they're not "live" feeds).
_SPARSE_STREAMS: frozenset[str] = frozenset({
    "discovery",         # collector refreshes hourly
    "control",           # WS subscribe acks / errors
    "gap",               # only on detected sequence gaps
    "resync",
    "error",
    "option_summary",    # Deribit REST poll every 5 min — at boundary
})


@dataclass(frozen=True)
class StreamSnapshot:
    written: int
    bytes: int
    last_write_us: int | None


def _alerts_logger() -> logging.Logger:
    """Lazy-init the alerts file logger so importing this module is cheap."""
    name = "datacollect.alerts"
    lg = logging.getLogger(name)
    if not lg.handlers:
        config.LOGS_DIR.mkdir(parents=True, exist_ok=True, mode=0o700)
        path = config.LOGS_DIR / "alerts.log"
        # Plain JSON-line format to disk (one alert per line).
        fh = logging.FileHandler(path, encoding="utf-8")
        fh.setFormatter(logging.Formatter("%(message)s"))
        lg.addHandler(fh)
        lg.setLevel(logging.INFO)
        lg.propagate = False
        try:
            os.chmod(path, 0o600)
        except OSError:
            pass
    return lg


def _emit_alert(kind: str, **fields: Any) -> None:
    body: dict[str, Any] = {
        "ts": time.time_ns() // 1000,
        "kind": kind,
    }
    body.update(fields)
    line = json.dumps(body, sort_keys=True, default=str)
    _alerts_logger().info(line)
    # Also surface on the structured logger so journalctl picks it up.
    log.warning("alert", kind=kind, **fields)


class HealthMonitor:
    def __init__(
        self,
        writer: RawWriter,
        *,
        raw_dir: Path | None = None,
        cfg: config.HealthConfig | None = None,
    ) -> None:
        self.writer = writer
        self.raw_dir = (raw_dir or config.RAW_DIR).resolve()
        self.cfg = cfg or config.HEALTH

        self._stop = asyncio.Event()
        self._tasks: list[asyncio.Task[Any]] = []
        # Per-stream snapshot at the start of each metrics window so we can
        # log deltas (events_per_window, bytes_per_window).
        self._prev_per_stream: dict[tuple[str, str], int] = {}
        self._prev_writer_stats = self.writer.stats()
        self._prev_metrics_t: float = time.monotonic()

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        self._tasks = [
            asyncio.create_task(self._check_loop(), name="health.checks"),
            asyncio.create_task(self._metrics_loop(), name="health.metrics"),
        ]
        log.info(
            "health_started",
            check_interval_s=self.cfg.check_interval_s,
            metrics_interval_s=self.cfg.metrics_interval_s,
            stream_stale_after_s=self.cfg.stream_stale_after_s,
            disk_free_alert_gb=self.cfg.disk_free_alert_gb,
            raw_dir_alert_gb=self.cfg.raw_dir_alert_gb,
        )

    async def stop(self) -> None:
        self._stop.set()
        for t in self._tasks:
            t.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []
        log.info("health_stopped")

    # ------------------------------------------------------------------
    # Check loop
    # ------------------------------------------------------------------

    async def _check_loop(self) -> None:
        # Run one immediate pass on start so missing streams etc. surface
        # before the first interval elapses.
        try:
            self._run_checks()
        except Exception:
            log.exception("health_check_failed")
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(
                    self._stop.wait(), timeout=self.cfg.check_interval_s
                )
                return
            except asyncio.TimeoutError:
                pass
            try:
                self._run_checks()
            except Exception:
                log.exception("health_check_failed")

    def _run_checks(self) -> None:
        now_us = time.time_ns() // 1000

        # Stream freshness: alert per (source, stream) that has gone stale.
        stale_threshold_us = self.cfg.stream_stale_after_s * 1_000_000
        for source, stream in self.writer.all_streams():
            if stream in _SPARSE_STREAMS:
                continue
            last = self.writer.last_write_us(source, stream)
            if last is None:
                continue
            age_us = now_us - last
            if age_us > stale_threshold_us:
                _emit_alert(
                    "stream_stale",
                    source=source,
                    stream=stream,
                    age_s=round(age_us / 1_000_000, 1),
                    threshold_s=self.cfg.stream_stale_after_s,
                )

        # Disk free on the volume holding /opt/datacollect/data.
        try:
            usage = shutil.disk_usage(self.raw_dir if self.raw_dir.exists() else config.ROOT)
            free_gb = usage.free / _GB
            if free_gb < self.cfg.disk_free_alert_gb:
                _emit_alert(
                    "disk_free_low",
                    free_gb=round(free_gb, 2),
                    threshold_gb=self.cfg.disk_free_alert_gb,
                )
        except OSError as e:
            log.warning("disk_usage_check_failed", error=repr(e))

        # Raw directory size — if compactor has been failing, this grows.
        try:
            size_gb = _dir_size_bytes(self.raw_dir) / _GB
            if size_gb > self.cfg.raw_dir_alert_gb:
                _emit_alert(
                    "raw_dir_too_large",
                    size_gb=round(size_gb, 2),
                    threshold_gb=self.cfg.raw_dir_alert_gb,
                )
        except OSError as e:
            log.warning("raw_dir_size_check_failed", error=repr(e))

    # ------------------------------------------------------------------
    # Metrics loop
    # ------------------------------------------------------------------

    async def _metrics_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(
                    self._stop.wait(), timeout=self.cfg.metrics_interval_s
                )
                return
            except asyncio.TimeoutError:
                pass
            try:
                self._emit_metrics()
            except Exception:
                log.exception("health_metrics_failed")

    def _emit_metrics(self) -> None:
        now_t = time.monotonic()
        elapsed_s = max(0.001, now_t - self._prev_metrics_t)

        cur_writer = self.writer.stats()
        prev_writer = self._prev_writer_stats
        delta_writer = {
            k: cur_writer.get(k, 0) - prev_writer.get(k, 0)
            for k in ("written", "bytes", "dropped_diskfull", "dropped_other")
        }

        # Per-stream rates. The writer's last_write_us alone doesn't tell us
        # event counts, so we read counters straight from the file system.
        per_stream: dict[str, dict[str, Any]] = {}
        for source, stream in self.writer.all_streams():
            key = f"{source}/{stream}"
            # Use the writer's last_write timestamp as a proxy for liveness.
            last_us = self.writer.last_write_us(source, stream)
            per_stream[key] = {
                "last_write_age_s": (
                    round((time.time_ns() // 1000 - last_us) / 1_000_000, 2)
                    if last_us is not None
                    else None
                ),
            }

        try:
            usage = shutil.disk_usage(
                self.raw_dir if self.raw_dir.exists() else config.ROOT
            )
            free_gb: float | None = round(usage.free / _GB, 2)
        except OSError:
            free_gb = None

        try:
            raw_size_gb: float | None = round(_dir_size_bytes(self.raw_dir) / _GB, 3)
        except OSError:
            raw_size_gb = None

        log.info(
            "metrics",
            elapsed_s=round(elapsed_s, 2),
            writer_total=cur_writer,
            writer_delta=delta_writer,
            events_per_s=round(delta_writer["written"] / elapsed_s, 2),
            bytes_per_s=round(delta_writer["bytes"] / elapsed_s, 2),
            free_gb=free_gb,
            raw_size_gb=raw_size_gb,
            streams=per_stream,
        )

        self._prev_writer_stats = cur_writer
        self._prev_metrics_t = now_t


def _dir_size_bytes(p: Path) -> int:
    if not p.exists():
        return 0
    total = 0
    for entry in p.rglob("*"):
        try:
            if entry.is_file():
                total += entry.stat().st_size
        except OSError:
            continue
    return total
