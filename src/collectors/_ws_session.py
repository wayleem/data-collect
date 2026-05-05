"""One reconnecting WebSocket session, parameterised by callbacks.

Used by every collector. The shape is small on purpose: connect, hand the
open connection to ``on_connect`` (subscribe + initial snapshots), then loop
``on_message`` until the socket dies, then back off and reconnect.

Heartbeat / dead-connection detection is delegated to the websockets
library's built-in ping/pong (``ping_interval`` / ``ping_timeout``). When a
peer goes silent the lib raises and we reconnect. We log every transition.
"""
from __future__ import annotations

import asyncio
import random
from collections.abc import Awaitable, Callable

import websockets
from websockets.asyncio.client import ClientConnection

from src.logging_setup import get_logger

OnConnect = Callable[[ClientConnection], Awaitable[None]]
OnMessage = Callable[[ClientConnection, str | bytes], Awaitable[None]]
OnDisconnect = Callable[[BaseException | None], Awaitable[None]]
HeadersFactory = Callable[[], dict[str, str]]


async def run_websocket(
    url: str,
    *,
    name: str,
    on_connect: OnConnect,
    on_message: OnMessage,
    stop: asyncio.Event,
    on_disconnect: OnDisconnect | None = None,
    headers_factory: HeadersFactory | None = None,
    static_headers: dict[str, str] | None = None,
    ping_interval_s: float = 20.0,
    ping_timeout_s: float = 30.0,
    open_timeout_s: float = 30.0,
    max_message_size: int = 16 * 1024 * 1024,
    initial_backoff_s: float = 1.0,
    max_backoff_s: float = 60.0,
) -> None:
    log = get_logger(f"ws.{name}")
    backoff = initial_backoff_s

    while not stop.is_set():
        # Build headers fresh per connection (signed-auth tokens are
        # timestamp-bound and must be regenerated on each connect).
        headers: dict[str, str] = {}
        if static_headers:
            headers.update(static_headers)
        if headers_factory:
            try:
                headers.update(headers_factory())
            except Exception as e:  # noqa: BLE001
                log.error("ws_headers_failed", error=repr(e))
                # Treat as a transient failure and retry after backoff.
                await _sleep_with_stop(stop, _jitter(backoff))
                backoff = min(max_backoff_s, backoff * 2)
                continue

        log.info("ws_connecting", url=url)
        try:
            async with websockets.connect(
                url,
                additional_headers=headers or None,
                ping_interval=ping_interval_s,
                ping_timeout=ping_timeout_s,
                open_timeout=open_timeout_s,
                max_size=max_message_size,
            ) as ws:
                log.info("ws_connected", url=url)
                backoff = initial_backoff_s
                try:
                    await on_connect(ws)
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("ws_on_connect_failed")
                    raise

                async for raw in ws:
                    if stop.is_set():
                        break
                    try:
                        await on_message(ws, raw)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        # Per spec: a single bad message must not kill the
                        # whole stream. Log it and keep reading.
                        log.exception("ws_on_message_failed")
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            log.warning("ws_disconnected", error=repr(e))
            if on_disconnect:
                try:
                    await on_disconnect(e)
                except Exception:
                    log.exception("ws_on_disconnect_failed")
        else:
            log.info("ws_closed_clean")
            if on_disconnect:
                try:
                    await on_disconnect(None)
                except Exception:
                    log.exception("ws_on_disconnect_failed")

        if stop.is_set():
            break

        sleep = _jitter(backoff)
        log.info("ws_reconnect_in", sleep_s=round(sleep, 2))
        await _sleep_with_stop(stop, sleep)
        backoff = min(max_backoff_s, backoff * 2)

    log.info("ws_runner_stopped")


def _jitter(backoff: float) -> float:
    return random.uniform(0, backoff)


async def _sleep_with_stop(stop: asyncio.Event, seconds: float) -> None:
    if seconds <= 0:
        return
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except asyncio.TimeoutError:
        pass
