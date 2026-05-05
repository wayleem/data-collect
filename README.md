# datacollect

24/7 collector for Kalshi prediction markets + Binance USD-M perp futures + Deribit options. Writes raw NDJSON locally, compacts to Parquet at 02:00 UTC, ships to Cloudflare R2.

## Bring up on a fresh VPS

Tested on Ubuntu 24.04. Run as root.

```bash
# 1. System user + repo
useradd -r -m -d /opt/datacollect -s /usr/sbin/nologin datacollect
git clone git@github.com:wayleem/data-collect.git /tmp/data-collect
rsync -a --exclude .git /tmp/data-collect/ /opt/datacollect/
chown -R datacollect:datacollect /opt/datacollect

# 2. Service-user runtime dirs
runuser -u datacollect -- mkdir -p /opt/datacollect/data/raw /opt/datacollect/data/parquet /opt/datacollect/logs
chmod 700 /opt/datacollect/data /opt/datacollect/data/raw /opt/datacollect/data/parquet /opt/datacollect/logs
mkdir -p /opt/datacollect/.cache && chown datacollect:datacollect /opt/datacollect/.cache

# 3. Install uv for the service user
runuser -u datacollect -- env HOME=/opt/datacollect bash -lc 'curl -LsSf https://astral.sh/uv/install.sh | sh'
runuser -u datacollect -- env HOME=/opt/datacollect bash -lc 'cd /opt/datacollect && /opt/datacollect/.local/bin/uv sync'

# 4. Secrets
cp /opt/datacollect/.env.example /opt/datacollect/.env
chown datacollect:datacollect /opt/datacollect/.env
chmod 600 /opt/datacollect/.env
$EDITOR /opt/datacollect/.env   # fill in R2_* and KALSHI_*

# Kalshi private key (PEM, RSA-PSS or Ed25519)
$EDITOR /opt/datacollect/.kalshi.pem
chown datacollect:datacollect /opt/datacollect/.kalshi.pem
chmod 600 /opt/datacollect/.kalshi.pem

# 5. systemd service
cp /opt/datacollect/systemd/datacollect.service /etc/systemd/system/datacollect.service
systemctl daemon-reload
systemctl enable --now datacollect
systemctl status datacollect
journalctl -u datacollect -f
```

## Components

| Path | What |
|------|------|
| `src/main.py` | asyncio orchestrator |
| `src/collectors/kalshi.py` | WS+REST, dynamic ticker discovery, gap detection |
| `src/collectors/binance.py` | hybrid WS+REST (see "regional notes") |
| `src/collectors/deribit.py` | 100ms-aggregated WS + REST option summaries |
| `src/storage/raw_writer.py` | NDJSON, daily rotation, ENOSPC-safe |
| `src/storage/r2_client.py` | boto3 wrapper; `python -m src.storage.r2_client {test,ls}` |
| `src/storage/compactor.py` | NDJSON→Parquet (ZSTD-3)→R2, 16-way parallel |
| `src/monitoring/healthcheck.py` | 60 s freshness/disk checks, 300 s metrics |

## Operations

```bash
# Run the compactor on demand (defaults to yesterday)
sudo -u datacollect /opt/datacollect/.local/bin/uv run --project /opt/datacollect \
  python -m src.storage.compactor --date 2026-05-04 --dry-run

# List R2 contents
sudo -u datacollect /opt/datacollect/.local/bin/uv run --project /opt/datacollect \
  python -m src.storage.r2_client ls --limit 100000 | wc -l

# DuckDB query against R2 Parquet
sudo -u datacollect /opt/datacollect/.local/bin/uv run --project /opt/datacollect \
  python scripts/duckdb_verify.py
```

## Regional notes

Binance Futures (`fstream.binance.com`) silently filters `aggTrade` and `markPrice` for some IP geos. The collector falls back to REST polling for those two streams when WS only delivers `depth20`. Tested unrestricted regions: US-east, Singapore. If you redeploy to an unrestricted region, simplify by adding `aggTrade` and `markPrice@1s` to `_WS_CHANNELS` in `src/collectors/binance.py` and removing the REST poll loops.

## Schema

Each NDJSON line:

```json
{
  "recv_ts_us": 1777938476076240,
  "recv_ts": "2026-05-04T23:47:56.076240Z",
  "source": "binance",
  "stream": "aggTrade",
  "contract": "btcusdt",
  "event_type": "aggTrade",
  "exchange_ts_ms": 1777938282023,
  "seq": null,
  "hash": "<sha256 of msg>",
  "msg": { /* exchange-native payload, untouched */ }
}
```

Parquet keeps the same shape; `msg` is a UTF-8 JSON string column. R2 layout is Hive-partitioned:

```
<bucket>/<source>/<stream>/year=YYYY/month=MM/day=DD/contract=<c>/data.parquet
<bucket>/_manifests/YYYY-MM-DD/manifest-<unix>.json
```
