"""Kalshi collector — WebSocket + REST.

Subscribes to ``orderbook_delta``, ``ticker`` and ``trade`` channels for
every open market under the configured series tickers. Discovers concrete
market tickers via REST every hour. Pulls a full REST orderbook snapshot
every 60 s per market for redundancy, and an extra snapshot on every WS
reconnect (event_type=``resync``) so post-processing can rebuild state.

Kalshi WS message shape (v2):
    {"type": "orderbook_delta"|"trade"|"ticker"|"subscribed"|"error"|...,
     "sid": <int>, "seq": <int>, "msg": {...}}
"""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Any

import aiohttp

from src import config
from src.collectors._ws_session import run_websocket
from src.collectors.kalshi_auth import KalshiSigner
from src.logging_setup import get_logger
from src.storage.raw_writer import RawWriter

log = get_logger("collector.kalshi")

_WS_PATH = "/trade-api/ws/v2"
_REST_BASE = config.KALSHI_REST_URL
_WS_URL = config.KALSHI_WS_URL


class KalshiCollector:
    def __init__(
        self,
        writer: RawWriter,
        *,
        series_tickers: list[str] | None = None,
        channels: list[str] | None = None,
        discovery_interval_s: int = config.KALSHI_DISCOVERY_INTERVAL,
        snapshot_interval_s: int = config.KALSHI_SNAPSHOT_INTERVAL,
    ) -> None:
        self.writer = writer
        self.series_tickers = list(series_tickers or config.KALSHI_SERIES)
        self.channels = list(channels or config.KALSHI_CHANNELS)
        self.discovery_interval_s = discovery_interval_s
        self.snapshot_interval_s = snapshot_interval_s

        self._signer: KalshiSigner | None = None
        self._tickers: set[str] = set()
        self._next_msg_id: int = 1
        # (channel, ticker) -> last seen seq number
        self._last_seq: dict[tuple[str, str], int] = {}

        self._stop = asyncio.Event()
        self._http: aiohttp.ClientSession | None = None
        self._tasks: list[asyncio.Task[Any]] = []
        # Deduped resyncs in flight to avoid hammering REST on a burst of
        # gap notifications for the same ticker.
        self._resync_in_flight: set[str] = set()

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        key_id = os.environ.get("KALSHI_KEY_ID", "").strip()
        key_path = os.environ.get("KALSHI_PRIVATE_KEY_PATH", "").strip()
        if not key_id or not key_path:
            raise RuntimeError(
                "KALSHI_KEY_ID and KALSHI_PRIVATE_KEY_PATH must be set in .env"
            )
        self._signer = KalshiSigner(key_id, Path(key_path))

        self._http = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=15),
        )

        # Initial discovery so the first WS connect knows what to subscribe to.
        try:
            await self._discover_tickers()
        except Exception:
            log.exception("kalshi_initial_discovery_failed")

        self._tasks = [
            asyncio.create_task(self._discovery_loop(), name="kalshi.discovery"),
            asyncio.create_task(self._snapshot_loop(), name="kalshi.snapshot"),
            asyncio.create_task(self._ws_loop(), name="kalshi.ws"),
        ]
        log.info(
            "kalshi_started",
            series=self.series_tickers,
            channels=self.channels,
            initial_tickers=len(self._tickers),
        )

    async def stop(self) -> None:
        self._stop.set()
        for t in self._tasks:
            t.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks = []
        if self._http is not None:
            await self._http.close()
            self._http = None
        log.info("kalshi_stopped")

    # ------------------------------------------------------------------
    # Discovery
    # ------------------------------------------------------------------

    async def _discovery_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(
                    self._stop.wait(), timeout=self.discovery_interval_s
                )
                return
            except asyncio.TimeoutError:
                pass
            try:
                await self._discover_tickers()
            except Exception:
                log.exception("kalshi_discovery_failed")

    async def _discover_tickers(self) -> None:
        assert self._http is not None
        new_tickers: set[str] = set()
        for series in self.series_tickers:
            cursor = ""
            while True:
                params: dict[str, Any] = {
                    "series_ticker": series,
                    "status": "open",
                    "limit": 200,
                }
                if cursor:
                    params["cursor"] = cursor
                try:
                    async with self._http.get(
                        f"{_REST_BASE}/markets", params=params
                    ) as resp:
                        if resp.status != 200:
                            log.warning(
                                "kalshi_discovery_http_error",
                                series=series,
                                status=resp.status,
                            )
                            break
                        data = await resp.json()
                except Exception:
                    log.exception("kalshi_discovery_request_failed", series=series)
                    break
                for m in data.get("markets", []):
                    t = m.get("ticker")
                    if t:
                        new_tickers.add(t)
                cursor = data.get("cursor") or ""
                if not cursor:
                    break

        added = new_tickers - self._tickers
        removed = self._tickers - new_tickers
        if added or removed or len(self._tickers) == 0:
            log.info(
                "kalshi_discovery",
                added=len(added),
                removed=len(removed),
                total=len(new_tickers),
            )
        # Persist the set so post-processing knows what we expected to hear.
        self.writer.write(
            "kalshi",
            "discovery",
            {"tickers": sorted(new_tickers), "series": self.series_tickers},
            event_type="discovery",
        )
        self._tickers = new_tickers

    # ------------------------------------------------------------------
    # REST snapshots
    # ------------------------------------------------------------------

    async def _snapshot_loop(self) -> None:
        while not self._stop.is_set():
            tickers = list(self._tickers)
            if not tickers:
                await asyncio.sleep(5)
                continue
            per_ticker_sleep = max(0.05, self.snapshot_interval_s / len(tickers))
            for ticker in tickers:
                if self._stop.is_set():
                    break
                try:
                    await self._fetch_orderbook(ticker, event_type="snapshot")
                except Exception:
                    log.exception("kalshi_snapshot_failed", ticker=ticker)
                try:
                    await asyncio.wait_for(
                        self._stop.wait(), timeout=per_ticker_sleep
                    )
                    return
                except asyncio.TimeoutError:
                    pass

    async def _fetch_orderbook(self, ticker: str, *, event_type: str) -> None:
        assert self._http is not None
        path = f"/markets/{ticker}/orderbook"
        url = f"{_REST_BASE}{path}"
        try:
            async with self._http.get(url) as resp:
                if resp.status == 429:
                    retry = float(resp.headers.get("Retry-After", "5") or 5)
                    log.warning(
                        "kalshi_rate_limited",
                        ticker=ticker,
                        retry_after_s=retry,
                    )
                    await asyncio.sleep(min(60.0, retry))
                    return
                if resp.status != 200:
                    log.warning(
                        "kalshi_orderbook_http_error",
                        ticker=ticker,
                        status=resp.status,
                    )
                    return
                data = await resp.json()
        except Exception:
            log.exception("kalshi_orderbook_request_failed", ticker=ticker)
            return

        self.writer.write(
            "kalshi",
            "orderbook_snapshot",
            data,
            contract=ticker,
            event_type=event_type,
        )

    # ------------------------------------------------------------------
    # WebSocket
    # ------------------------------------------------------------------

    async def _ws_loop(self) -> None:
        async def on_connect(ws: Any) -> None:
            tickers = list(self._tickers)
            await self._subscribe(ws, tickers)
            # Per spec: pull a fresh REST snapshot per market on every reconnect
            # so post-processing can recover state (event_type=resync).
            for t in tickers:
                if self._stop.is_set():
                    break
                try:
                    await self._fetch_orderbook(t, event_type="resync")
                except Exception:
                    log.exception("kalshi_resync_failed", ticker=t)

        async def on_message(_ws: Any, raw: str | bytes) -> None:
            try:
                msg = json.loads(raw)
            except (TypeError, ValueError):
                log.warning("kalshi_bad_json", n=len(raw) if hasattr(raw, "__len__") else 0)
                return
            await self._dispatch(msg)

        def headers_factory() -> dict[str, str]:
            assert self._signer is not None
            return self._signer.sign("GET", _WS_PATH)

        await run_websocket(
            _WS_URL,
            name="kalshi",
            on_connect=on_connect,
            on_message=on_message,
            stop=self._stop,
            headers_factory=headers_factory,
        )

    async def _subscribe(self, ws: Any, tickers: list[str]) -> None:
        if not tickers:
            log.warning("kalshi_subscribe_no_tickers")
            return
        chunk_size = 100
        for channel in self.channels:
            for i in range(0, len(tickers), chunk_size):
                chunk = tickers[i : i + chunk_size]
                msg_id = self._next_msg_id
                self._next_msg_id += 1
                payload = {
                    "id": msg_id,
                    "cmd": "subscribe",
                    "params": {
                        "channels": [channel],
                        "market_tickers": chunk,
                    },
                }
                await ws.send(json.dumps(payload))
                log.info(
                    "kalshi_subscribe_sent",
                    channel=channel,
                    n_tickers=len(chunk),
                    msg_id=msg_id,
                )

    async def _dispatch(self, msg: dict[str, Any]) -> None:
        msg_type = msg.get("type") or ""
        inner = msg.get("msg") if isinstance(msg.get("msg"), dict) else {}
        ticker = inner.get("market_ticker") or inner.get("ticker") if isinstance(inner, dict) else None
        seq = msg.get("seq")

        if msg_type in ("subscribed", "ok"):
            log.info("kalshi_subscribe_ack", body=inner)
            self.writer.write("kalshi", "control", msg, event_type=msg_type)
            return
        if msg_type == "error":
            log.error("kalshi_ws_error", body=msg)
            self.writer.write("kalshi", "control", msg, event_type="error")
            return

        # Sequence-gap detection per (channel, ticker).
        if isinstance(seq, int) and ticker:
            key = (msg_type, ticker)
            prev = self._last_seq.get(key)
            if prev is not None and seq != prev + 1:
                log.warning(
                    "kalshi_seq_gap",
                    channel=msg_type,
                    ticker=ticker,
                    prev=prev,
                    got=seq,
                    delta=seq - prev,
                )
                self.writer.write(
                    "kalshi",
                    "gap",
                    {"channel": msg_type, "ticker": ticker, "prev": prev, "got": seq},
                    contract=ticker,
                    event_type="gap",
                    seq=seq,
                )
                self._schedule_resync(ticker)
            self._last_seq[key] = seq

        # Persist the raw message under a stream named after the channel.
        # Channels: orderbook_delta, ticker, trade — each gets its own NDJSON
        # file via raw_writer's (source, stream) keying.
        self.writer.write(
            "kalshi",
            msg_type or "unknown",
            msg,
            contract=ticker if isinstance(ticker, str) else None,
            event_type=msg_type or None,
            seq=seq if isinstance(seq, int) else None,
        )

    def _schedule_resync(self, ticker: str) -> None:
        if ticker in self._resync_in_flight:
            return
        self._resync_in_flight.add(ticker)

        async def _do() -> None:
            try:
                await self._fetch_orderbook(ticker, event_type="resync_gap")
            finally:
                self._resync_in_flight.discard(ticker)

        asyncio.create_task(_do(), name=f"kalshi.resync.{ticker}")
