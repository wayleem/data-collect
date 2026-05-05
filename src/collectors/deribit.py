"""Deribit collector — WebSocket + REST.

Public WS subscriptions:
  * ticker.{currency}-PERPETUAL.100ms        (perp last/index/funding)
  * book.{currency}-PERPETUAL.none.20.100ms  (perp top-20)
  * trades.{currency}-PERPETUAL.100ms        (perp trades)
  * deribit_price_index.{currency}_usd       (spot index)
  * deribit_volatility_index.{currency}_usd  (DVOL)
  * ticker.{option_instrument}.100ms         (only options with ≤30d expiry)
  * trades.{option_instrument}.100ms

Note: ``raw`` interval requires authentication since 2024 ("13778
raw_subscriptions_not_available_for_unauthorized"). We use the public
``100ms`` aggregation everywhere — 10 Hz updates are plenty for analytics.

Long-dated options (>30d) are polled via REST every 5 min by calling
``/public/get_book_summary_by_currency?currency=BTC&kind=option``, which
returns mid/mark/volume/OI for every option in one shot.

Discovery refresh: every hour, fetch ``/public/get_instruments`` for each
currency and re-subscribe (unsubscribing dropped expiries first).
"""
from __future__ import annotations

import asyncio
import json
import time
from typing import Any

import aiohttp

from src import config
from src.collectors._ws_session import run_websocket
from src.logging_setup import get_logger
from src.storage.raw_writer import RawWriter

log = get_logger("collector.deribit")

_30_DAYS_MS = config.DERIBIT_OPTION_STREAM_MAX_DAYS * 24 * 3600 * 1000


def _perp_channels(currency: str) -> list[str]:
    cur = currency.upper()
    return [
        f"ticker.{cur}-PERPETUAL.100ms",
        f"book.{cur}-PERPETUAL.none.20.100ms",
        f"trades.{cur}-PERPETUAL.100ms",
    ]


def _index_channels(currency: str) -> list[str]:
    cur = currency.lower()
    return [
        f"deribit_price_index.{cur}_usd",
        f"deribit_volatility_index.{cur}_usd",
    ]


def _option_channels(instrument: str) -> list[str]:
    return [
        f"ticker.{instrument}.100ms",
        f"trades.{instrument}.100ms",
    ]


class DeribitCollector:
    def __init__(
        self,
        writer: RawWriter,
        *,
        currencies: list[str] | None = None,
        option_stream_max_days: int = config.DERIBIT_OPTION_STREAM_MAX_DAYS,
        long_poll_interval_s: int = config.DERIBIT_LONG_DATED_POLL_INTERVAL_S,
        discovery_interval_s: int = 3600,
    ) -> None:
        self.writer = writer
        self.currencies = list(currencies or config.DERIBIT_CURRENCIES)
        self.option_stream_max_days = option_stream_max_days
        self.long_poll_interval_s = long_poll_interval_s
        self.discovery_interval_s = discovery_interval_s

        self._stop = asyncio.Event()
        self._http: aiohttp.ClientSession | None = None
        self._tasks: list[asyncio.Task[Any]] = []

        # Streamed (short-dated) option instruments by currency
        self._stream_options: dict[str, set[str]] = {c: set() for c in self.currencies}
        # All known option instruments by currency (used for REST summary scope check)
        self._all_options: dict[str, set[str]] = {c: set() for c in self.currencies}
        # Active WS — set when on_connect runs so discovery loop can update subs
        self._ws: Any = None
        self._next_id = 1

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        self._http = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=20),
        )

        try:
            await self._discover()
        except Exception:
            log.exception("deribit_initial_discovery_failed")

        self._tasks = [
            asyncio.create_task(self._discovery_loop(), name="deribit.discovery"),
            asyncio.create_task(self._long_poll_loop(), name="deribit.longpoll"),
            asyncio.create_task(self._ws_loop(), name="deribit.ws"),
        ]
        log.info(
            "deribit_started",
            currencies=self.currencies,
            stream_options={c: len(s) for c, s in self._stream_options.items()},
            all_options={c: len(s) for c, s in self._all_options.items()},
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
        log.info("deribit_stopped")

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
                await self._discover()
            except Exception:
                log.exception("deribit_discovery_failed")
            # If WS already up, sync subscriptions to the new option set.
            if self._ws is not None:
                try:
                    await self._sync_option_subscriptions(self._ws)
                except Exception:
                    log.exception("deribit_resub_failed")

    async def _discover(self) -> None:
        assert self._http is not None
        now_ms = int(time.time() * 1000)
        cutoff_ms = now_ms + _30_DAYS_MS
        new_stream_opts: dict[str, set[str]] = {c: set() for c in self.currencies}
        new_all_opts: dict[str, set[str]] = {c: set() for c in self.currencies}

        for cur in self.currencies:
            url = f"{config.DERIBIT_REST_URL}/public/get_instruments"
            params = {"currency": cur, "kind": "option", "expired": "false"}
            try:
                async with self._http.get(url, params=params) as resp:
                    if resp.status != 200:
                        log.warning(
                            "deribit_get_instruments_http_error",
                            currency=cur,
                            status=resp.status,
                        )
                        continue
                    data = await resp.json()
            except Exception:
                log.exception("deribit_get_instruments_failed", currency=cur)
                continue

            for inst in data.get("result", []):
                if inst.get("state") != "open":
                    continue
                name = inst.get("instrument_name")
                exp = inst.get("expiration_timestamp")
                if not isinstance(name, str) or not isinstance(exp, int):
                    continue
                new_all_opts[cur].add(name)
                if exp <= cutoff_ms:
                    new_stream_opts[cur].add(name)

        # Persist a discovery record per currency.
        for cur in self.currencies:
            self.writer.write(
                "deribit",
                "discovery",
                {
                    "currency": cur,
                    "all_options": sorted(new_all_opts[cur]),
                    "streamed_options": sorted(new_stream_opts[cur]),
                },
                contract=cur,
                event_type="discovery",
            )
            added = new_stream_opts[cur] - self._stream_options.get(cur, set())
            removed = self._stream_options.get(cur, set()) - new_stream_opts[cur]
            log.info(
                "deribit_discovery",
                currency=cur,
                all=len(new_all_opts[cur]),
                streamed=len(new_stream_opts[cur]),
                added=len(added),
                removed=len(removed),
            )

        self._stream_options = new_stream_opts
        self._all_options = new_all_opts

    # ------------------------------------------------------------------
    # REST polling for long-dated options
    # ------------------------------------------------------------------

    async def _long_poll_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await self._fetch_book_summary()
            except Exception:
                log.exception("deribit_long_poll_failed")
            try:
                await asyncio.wait_for(
                    self._stop.wait(), timeout=self.long_poll_interval_s
                )
                return
            except asyncio.TimeoutError:
                pass

    async def _fetch_book_summary(self) -> None:
        assert self._http is not None
        for cur in self.currencies:
            url = f"{config.DERIBIT_REST_URL}/public/get_book_summary_by_currency"
            params = {"currency": cur, "kind": "option"}
            try:
                async with self._http.get(url, params=params) as resp:
                    if resp.status != 200:
                        log.warning(
                            "deribit_book_summary_http_error",
                            currency=cur,
                            status=resp.status,
                        )
                        continue
                    data = await resp.json()
            except Exception:
                log.exception("deribit_book_summary_failed", currency=cur)
                continue

            results = data.get("result")
            if not isinstance(results, list):
                continue
            for row in results:
                if not isinstance(row, dict):
                    continue
                inst = row.get("instrument_name")
                self.writer.write(
                    "deribit",
                    "option_summary",
                    row,
                    contract=inst if isinstance(inst, str) else None,
                    event_type="option_summary",
                    exchange_ts_ms=row.get("creation_timestamp")
                    if isinstance(row.get("creation_timestamp"), int)
                    else None,
                )

    # ------------------------------------------------------------------
    # WebSocket
    # ------------------------------------------------------------------

    async def _ws_loop(self) -> None:
        async def on_connect(ws: Any) -> None:
            self._ws = ws
            await self._subscribe_initial(ws)

        async def on_message(_ws: Any, raw: str | bytes) -> None:
            try:
                msg = json.loads(raw)
            except (TypeError, ValueError):
                log.warning("deribit_bad_json")
                return
            await self._dispatch(msg)

        async def on_disconnect(_e: BaseException | None) -> None:
            self._ws = None

        await run_websocket(
            config.DERIBIT_WS_URL,
            name="deribit",
            on_connect=on_connect,
            on_message=on_message,
            on_disconnect=on_disconnect,
            stop=self._stop,
        )

    async def _subscribe_initial(self, ws: Any) -> None:
        channels: list[str] = []
        for cur in self.currencies:
            channels.extend(_perp_channels(cur))
            channels.extend(_index_channels(cur))
            for inst in sorted(self._stream_options.get(cur, set())):
                channels.extend(_option_channels(inst))
        await self._send_subscribe(ws, channels)
        log.info("deribit_subscribed_initial", n_channels=len(channels))

    async def _sync_option_subscriptions(self, ws: Any) -> None:
        # Build the current expected option-channel set from _stream_options.
        expected: set[str] = set()
        for cur in self.currencies:
            for inst in self._stream_options.get(cur, set()):
                for ch in _option_channels(inst):
                    expected.add(ch)
        # We don't track exactly what's subscribed — Deribit will silently
        # ignore duplicate subscribes — so just send subscribe for the full
        # expected set. New ones get added; old expirations naturally drop
        # off the server when the instrument expires.
        await self._send_subscribe(ws, sorted(expected))
        log.info("deribit_resub_options", n_channels=len(expected))

    async def _send_subscribe(self, ws: Any, channels: list[str]) -> None:
        if not channels:
            return
        # Chunk to keep individual messages reasonable.
        chunk = 200
        for i in range(0, len(channels), chunk):
            sub = {
                "jsonrpc": "2.0",
                "id": self._next_id,
                "method": "public/subscribe",
                "params": {"channels": channels[i : i + chunk]},
            }
            self._next_id += 1
            await ws.send(json.dumps(sub))

    async def _dispatch(self, msg: dict[str, Any]) -> None:
        # JSON-RPC ack to a subscribe call: {"id": N, "result": [...]}
        if "id" in msg and "method" not in msg:
            err = msg.get("error")
            if err:
                log.error("deribit_subscribe_error", error=err)
                self.writer.write("deribit", "control", msg, event_type="error")
            else:
                # Subscribe ack — write to control stream so we can audit
                # which channels actually got accepted.
                self.writer.write(
                    "deribit",
                    "control",
                    msg,
                    event_type="subscribed",
                )
            return
        if msg.get("method") != "subscription":
            self.writer.write("deribit", "control", msg, event_type="other")
            return

        params = msg.get("params") or {}
        channel = params.get("channel") or ""
        data = params.get("data")
        stream_key, contract, ts_ms = self._classify(channel, data)
        self.writer.write(
            "deribit",
            stream_key,
            data,
            contract=contract,
            event_type=stream_key,
            exchange_ts_ms=ts_ms,
        )

    @staticmethod
    def _classify(channel: str, data: Any) -> tuple[str, str | None, int | None]:
        # channel forms:
        #   ticker.<inst>.100ms
        #   trades.<inst>.100ms
        #   book.<inst>.none.20.100ms
        #   deribit_price_index.<cur>_usd
        #   deribit_volatility_index.<cur>_usd
        contract: str | None = None
        ts_ms: int | None = None
        prefix = channel.split(".", 1)[0] if "." in channel else channel
        rest = channel.split(".", 1)[1] if "." in channel else ""

        if prefix in ("ticker", "trades"):
            inst = rest.rsplit(".", 1)[0]
            contract = inst
            stream_key = prefix
            if isinstance(data, dict):
                t = data.get("timestamp")
                if isinstance(t, int):
                    ts_ms = t
            elif isinstance(data, list) and data:
                first = data[0]
                if isinstance(first, dict):
                    t = first.get("timestamp")
                    if isinstance(t, int):
                        ts_ms = t
        elif prefix == "book":
            # book.<inst>.<group>.<depth>.<interval>
            parts = rest.split(".")
            contract = parts[0] if parts else None
            stream_key = "book"
            if isinstance(data, dict):
                t = data.get("timestamp")
                if isinstance(t, int):
                    ts_ms = t
        elif prefix == "deribit_price_index":
            stream_key = "price_index"
            contract = rest  # e.g. "btc_usd"
            if isinstance(data, dict) and isinstance(data.get("timestamp"), int):
                ts_ms = data["timestamp"]
        elif prefix == "deribit_volatility_index":
            stream_key = "volatility_index"
            contract = rest
            if isinstance(data, dict) and isinstance(data.get("timestamp"), int):
                ts_ms = data["timestamp"]
        else:
            stream_key = prefix or "unknown"

        return stream_key, contract, ts_ms
