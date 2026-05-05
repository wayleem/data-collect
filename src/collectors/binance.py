"""Binance USD-M perpetual futures collector — hybrid WS + REST.

This VPS (MY-region, Hostinger) is partially restricted by Binance: the
``fstream.binance.com`` WS will accept any subscription but only delivers
``depth20``. ``aggTrade`` and ``markPrice`` are silently filtered. REST is
unrestricted, so we fall back to polling those two streams. Output shape
matches the WS path so downstream code is identical regardless of source.

Streams produced (raw_writer ``stream`` keys):
  * ``depth20``         WS push, top-20 levels every 100 ms
  * ``aggTrade``        REST poll /fapi/v1/aggTrades, deduped by aggTrade id
  * ``markPrice``       REST poll /fapi/v1/premiumIndex (1 Hz)
  * ``depth_snapshot``  REST /fapi/v1/depth?limit=1000 every 60 s and on
                        WS reconnect (event_type=resync)
"""
from __future__ import annotations

import asyncio
import json
from typing import Any
from urllib.parse import quote

import aiohttp

from src import config
from src.collectors._ws_session import run_websocket
from src.logging_setup import get_logger
from src.storage.raw_writer import RawWriter

log = get_logger("collector.binance")

# WS — only depth works from this region; subscribe to that alone.
_WS_CHANNELS: dict[str, str] = {"depth20@100ms": "depth20"}


def _ws_url(symbols: list[str]) -> str:
    streams: list[str] = []
    for sym in symbols:
        for chan in _WS_CHANNELS:
            streams.append(f"{sym}@{chan}")
    return f"{config.BINANCE_WS_URL}?streams={'/'.join(quote(s, safe='@') for s in streams)}"


class BinanceCollector:
    def __init__(
        self,
        writer: RawWriter,
        *,
        symbols: list[str] | None = None,
        snapshot_interval_s: int = 60,
        aggtrade_poll_interval_s: float = 2.0,
        markprice_poll_interval_s: float = 1.0,
    ) -> None:
        self.writer = writer
        self.symbols = [s.lower() for s in (symbols or config.BINANCE_SYMBOLS)]
        self.snapshot_interval_s = snapshot_interval_s
        self.aggtrade_poll_interval_s = aggtrade_poll_interval_s
        self.markprice_poll_interval_s = markprice_poll_interval_s

        self._stop = asyncio.Event()
        self._http: aiohttp.ClientSession | None = None
        self._tasks: list[asyncio.Task[Any]] = []
        # depth gap detection: per-symbol last update id
        self._last_depth_u: dict[str, int] = {}
        # aggTrade dedup: per-symbol last seen aggTrade id
        self._last_agg_id: dict[str, int] = {}

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        self._http = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=15),
        )
        self._tasks = [
            asyncio.create_task(self._snapshot_loop(), name="binance.snapshot"),
            asyncio.create_task(self._ws_loop(), name="binance.ws"),
            asyncio.create_task(self._aggtrade_poll_loop(), name="binance.aggtrade"),
            asyncio.create_task(self._markprice_poll_loop(), name="binance.markprice"),
        ]
        log.info(
            "binance_started",
            symbols=self.symbols,
            note="WS=depth only; aggTrade & markPrice via REST poll due to IP geo restriction",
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
        log.info("binance_stopped")

    # ------------------------------------------------------------------
    # REST snapshot loop (full depth=1000 book every 60s/sym)
    # ------------------------------------------------------------------

    async def _snapshot_loop(self) -> None:
        while not self._stop.is_set():
            for sym in self.symbols:
                if self._stop.is_set():
                    break
                try:
                    await self._fetch_depth_snapshot(sym, event_type="snapshot")
                except Exception:
                    log.exception("binance_snapshot_failed", symbol=sym)
                spread = max(1.0, self.snapshot_interval_s / max(1, len(self.symbols)))
                if await _wait_or_stop(self._stop, spread):
                    return

    async def _fetch_depth_snapshot(self, symbol: str, *, event_type: str) -> None:
        assert self._http is not None
        url = f"{config.BINANCE_REST_URL}/fapi/v1/depth"
        params = {"symbol": symbol.upper(), "limit": 1000}
        data = await self._get_json(url, params, label="depth")
        if data is None:
            return
        self.writer.write(
            "binance",
            "depth_snapshot",
            data,
            contract=symbol,
            event_type=event_type,
            exchange_ts_ms=data.get("E") if isinstance(data, dict) else None,
        )

    # ------------------------------------------------------------------
    # REST poll loops (aggTrade + markPrice)
    # ------------------------------------------------------------------

    async def _aggtrade_poll_loop(self) -> None:
        # Poll /aggTrades for each symbol; dedupe by aggTrade id so we never
        # re-emit the same trade and never lose one within the API window.
        while not self._stop.is_set():
            for sym in self.symbols:
                if self._stop.is_set():
                    break
                try:
                    await self._poll_aggtrade(sym)
                except Exception:
                    log.exception("binance_aggtrade_poll_failed", symbol=sym)
            if await _wait_or_stop(self._stop, self.aggtrade_poll_interval_s):
                return

    async def _poll_aggtrade(self, symbol: str) -> None:
        assert self._http is not None
        url = f"{config.BINANCE_REST_URL}/fapi/v1/aggTrades"
        # limit=1000 = ~last few seconds of trades on liquid pairs.
        params = {"symbol": symbol.upper(), "limit": 1000}
        data = await self._get_json(url, params, label="aggTrade")
        if not isinstance(data, list):
            return
        last_seen = self._last_agg_id.get(symbol, 0)
        new_max = last_seen
        new_count = 0
        for t in data:
            agg_id = t.get("a") if isinstance(t, dict) else None
            if not isinstance(agg_id, int):
                continue
            if agg_id <= last_seen:
                continue
            new_count += 1
            if agg_id > new_max:
                new_max = agg_id
            self.writer.write(
                "binance",
                "aggTrade",
                t,
                contract=symbol,
                event_type="aggTrade",
                exchange_ts_ms=t.get("T") if isinstance(t.get("T"), int) else None,
            )
        if new_count and last_seen and data:
            first = data[0] if isinstance(data[0], dict) else {}
            oldest = first.get("a") if isinstance(first.get("a"), int) else 0
            if isinstance(oldest, int) and oldest > last_seen + 1000:
                # We polled too slowly: oldest trade returned is newer than
                # last_seen + 1, meaning Binance rolled past our window.
                log.warning(
                    "binance_aggtrade_window_lag",
                    symbol=symbol,
                    last_seen=last_seen,
                    oldest_returned=oldest,
                )
        if new_count:
            self._last_agg_id[symbol] = new_max

    async def _markprice_poll_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await self._poll_markprice_all()
            except Exception:
                log.exception("binance_markprice_poll_failed")
            if await _wait_or_stop(self._stop, self.markprice_poll_interval_s):
                return

    async def _poll_markprice_all(self) -> None:
        # Single REST call returns all symbols' premium index; we filter.
        assert self._http is not None
        url = f"{config.BINANCE_REST_URL}/fapi/v1/premiumIndex"
        data = await self._get_json(url, None, label="premiumIndex")
        if not isinstance(data, list):
            return
        wanted = {s.upper() for s in self.symbols}
        for row in data:
            if not isinstance(row, dict):
                continue
            sym = row.get("symbol")
            if not isinstance(sym, str) or sym not in wanted:
                continue
            self.writer.write(
                "binance",
                "markPrice",
                row,
                contract=sym.lower(),
                event_type="markPrice",
                exchange_ts_ms=row.get("time") if isinstance(row.get("time"), int) else None,
            )

    # ------------------------------------------------------------------
    # WebSocket (depth20 only, due to IP geo restriction)
    # ------------------------------------------------------------------

    async def _ws_loop(self) -> None:
        url = _ws_url(self.symbols)

        async def on_connect(_ws: Any) -> None:
            for sym in self.symbols:
                if self._stop.is_set():
                    break
                try:
                    await self._fetch_depth_snapshot(sym, event_type="resync")
                except Exception:
                    log.exception("binance_resync_failed", symbol=sym)

        async def on_message(_ws: Any, raw: str | bytes) -> None:
            try:
                env = json.loads(raw)
            except (TypeError, ValueError):
                log.warning("binance_bad_json")
                return
            await self._dispatch_ws(env)

        await run_websocket(
            url,
            name="binance",
            on_connect=on_connect,
            on_message=on_message,
            stop=self._stop,
        )

    async def _dispatch_ws(self, env: dict[str, Any]) -> None:
        stream_full = env.get("stream") or ""
        data = env.get("data") if isinstance(env.get("data"), dict) else {}
        if not isinstance(data, dict):
            data = {}
        parts = stream_full.split("@", 1)
        symbol = parts[0] if parts else None
        suffix = parts[1] if len(parts) > 1 else ""
        stream_key = _WS_CHANNELS.get(suffix, suffix.split("@", 1)[0] or "unknown")
        ts_ms = data.get("E") if isinstance(data.get("E"), int) else None

        # depth20 gap detection: pu (prev update id) should match prior u.
        if stream_key == "depth20" and isinstance(symbol, str):
            pu = data.get("pu")
            prev_u = self._last_depth_u.get(symbol)
            if isinstance(pu, int) and prev_u is not None and pu != prev_u:
                log.warning(
                    "binance_depth_gap", symbol=symbol, prev_u=prev_u, pu=pu
                )
                self.writer.write(
                    "binance",
                    "gap",
                    {"symbol": symbol, "prev_u": prev_u, "pu": pu},
                    contract=symbol,
                    event_type="gap",
                )
            u = data.get("u")
            if isinstance(u, int):
                self._last_depth_u[symbol] = u

        self.writer.write(
            "binance",
            stream_key,
            data,
            contract=symbol,
            event_type=stream_key,
            exchange_ts_ms=ts_ms,
        )

    # ------------------------------------------------------------------
    # HTTP helper
    # ------------------------------------------------------------------

    async def _get_json(
        self, url: str, params: dict[str, Any] | None, *, label: str
    ) -> Any:
        assert self._http is not None
        try:
            async with self._http.get(url, params=params) as resp:
                if resp.status == 429:
                    retry = float(resp.headers.get("Retry-After", "5") or 5)
                    log.warning(
                        "binance_rate_limited", label=label, retry_after_s=retry
                    )
                    await asyncio.sleep(min(60.0, retry))
                    return None
                if resp.status != 200:
                    log.warning(
                        "binance_http_error", label=label, status=resp.status
                    )
                    return None
                return await resp.json()
        except Exception:
            log.exception("binance_http_request_failed", label=label)
            return None


async def _wait_or_stop(stop: asyncio.Event, seconds: float) -> bool:
    """Sleep, returning True if stop fired during the wait."""
    if seconds <= 0:
        return stop.is_set()
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
        return True
    except asyncio.TimeoutError:
        return False
