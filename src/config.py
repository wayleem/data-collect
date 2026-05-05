"""Static configuration: subscription targets, paths, knobs.

Contract subscriptions are intentionally specified as *series tickers* rather
than fully-qualified market tickers — concrete tickers expire and are
rediscovered at runtime by the Kalshi collector via GET /markets.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

ROOT: Path = Path("/opt/datacollect")
DATA_DIR: Path = ROOT / "data"
RAW_DIR: Path = DATA_DIR / "raw"
PARQUET_DIR: Path = DATA_DIR / "parquet"
LOGS_DIR: Path = ROOT / "logs"
STATE_DIR: Path = ROOT / "data" / "state"


# ---------------------------------------------------------------------------
# Kalshi
# ---------------------------------------------------------------------------

KALSHI_WS_URL: str = "wss://api.elections.kalshi.com/trade-api/ws/v2"
KALSHI_REST_URL: str = "https://api.elections.kalshi.com/trade-api/v2"

# Series tickers to subscribe to. Concrete market tickers under each series
# are discovered dynamically (status=open).
KALSHI_SERIES: list[str] = [
    "KXBTCD",     # BTC daily
    "KXBTC",      # BTC hourly
    "KXBTC15M",   # BTC 15-minute
    "KXETHD",     # ETH daily
    "KXETH",      # ETH hourly
]

KALSHI_CHANNELS: list[str] = ["orderbook_delta", "ticker", "trade"]

# How often to refresh the active market list per series (seconds).
KALSHI_DISCOVERY_INTERVAL: int = 3600
# How often to pull a full REST orderbook snapshot per market (seconds).
KALSHI_SNAPSHOT_INTERVAL: int = 60


# ---------------------------------------------------------------------------
# Binance USD-M futures
# ---------------------------------------------------------------------------

BINANCE_WS_URL: str = "wss://fstream.binance.com/stream"
BINANCE_REST_URL: str = "https://fapi.binance.com"
BINANCE_SYMBOLS: list[str] = ["btcusdt", "ethusdt", "solusdt"]
BINANCE_DEPTH_LEVELS: int = 20
BINANCE_DEPTH_INTERVAL_MS: int = 100


# ---------------------------------------------------------------------------
# Deribit
# ---------------------------------------------------------------------------

DERIBIT_WS_URL: str = "wss://www.deribit.com/ws/api/v2"
DERIBIT_REST_URL: str = "https://www.deribit.com/api/v2"
DERIBIT_CURRENCIES: list[str] = ["BTC", "ETH"]
DERIBIT_OPTION_STREAM_MAX_DAYS: int = 30
DERIBIT_LONG_DATED_POLL_INTERVAL_S: int = 300


# ---------------------------------------------------------------------------
# Storage / compaction
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class CompactorConfig:
    daily_run_hour_utc: int = 2
    parquet_compression: str = "zstd"
    parquet_compression_level: int = 3
    raw_retention_days: int = 3


COMPACTOR: CompactorConfig = CompactorConfig()


# ---------------------------------------------------------------------------
# Health / monitoring
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class HealthConfig:
    check_interval_s: int = 60
    metrics_interval_s: int = 300
    stream_stale_after_s: int = 300
    disk_free_alert_gb: int = 10
    raw_dir_alert_gb: int = 50


HEALTH: HealthConfig = HealthConfig()


# ---------------------------------------------------------------------------
# Subscriptions registry — populated by collectors at startup so the health
# monitor and metrics modules can iterate over a single source of truth.
# ---------------------------------------------------------------------------

@dataclass
class StreamRegistry:
    streams: dict[str, dict[str, object]] = field(default_factory=dict)


REGISTRY: StreamRegistry = StreamRegistry()
