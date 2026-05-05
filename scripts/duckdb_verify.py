"""Run a few DuckDB queries directly against the R2-hosted Parquet to
verify the compactor produced sensible, queryable data."""
from __future__ import annotations

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import duckdb
from dotenv import load_dotenv

load_dotenv("/opt/datacollect/.env")

ACCT = os.environ["R2_ACCOUNT_ID"]
KEY_ID = os.environ["R2_ACCESS_KEY_ID"]
SECRET = os.environ["R2_SECRET_ACCESS_KEY"]
BUCKET = os.environ["R2_BUCKET"]

def _print_table(cur) -> None:
    cols = [d[0] for d in cur.description]
    rows = cur.fetchall()
    widths = [max(len(str(c)), max((len(str(r[i])) for r in rows), default=0))
              for i, c in enumerate(cols)]
    fmt = "  ".join(f"{{:<{w}}}" for w in widths)
    print(fmt.format(*cols))
    print("  ".join("-" * w for w in widths))
    for r in rows:
        print(fmt.format(*[str(x) for x in r]))


conn = duckdb.connect()
conn.execute("INSTALL httpfs;")
conn.execute("LOAD httpfs;")
conn.execute(f"SET s3_endpoint='{ACCT}.r2.cloudflarestorage.com';")
conn.execute(f"SET s3_access_key_id='{KEY_ID}';")
conn.execute(f"SET s3_secret_access_key='{SECRET}';")
conn.execute("SET s3_url_style='path';")
conn.execute("SET s3_region='auto';")

URI = f"s3://{BUCKET}"

print("=== overall row count by source/stream ===")
q = f"""
SELECT
    source, stream, COUNT(*) AS rows, COUNT(DISTINCT contract) AS contracts
FROM read_parquet('{URI}/*/*/year=2026/month=05/day=04/**/*.parquet',
                  hive_partitioning=true)
GROUP BY source, stream
ORDER BY rows DESC
"""
_print_table(conn.execute(q))

print()
print("=== top 5 binance/aggTrade rows (price/volume sanity) ===")
q = f"""
SELECT
    contract,
    recv_ts_us,
    json_extract_string(msg, '$.p') AS price,
    json_extract_string(msg, '$.q') AS qty,
    json_extract(msg, '$.m') AS buyer_is_maker
FROM read_parquet('{URI}/binance/aggTrade/year=2026/month=05/day=04/**/*.parquet',
                  hive_partitioning=true)
ORDER BY recv_ts_us
LIMIT 5
"""
_print_table(conn.execute(q))

print()
print("=== deribit price_index latest sample (BTC + ETH) ===")
q = f"""
SELECT
    contract,
    recv_ts,
    CAST(json_extract_string(msg, '$.price') AS DOUBLE) AS index_price
FROM read_parquet('{URI}/deribit/price_index/year=2026/month=05/day=04/**/*.parquet',
                  hive_partitioning=true)
ORDER BY recv_ts_us DESC
LIMIT 4
"""
_print_table(conn.execute(q))

print()
print("=== deribit option_summary unique strikes for BTC nearest expiry ===")
q = f"""
SELECT
    contract,
    CAST(json_extract_string(msg, '$.mark_price') AS DOUBLE) AS mark,
    CAST(json_extract_string(msg, '$.mark_iv') AS DOUBLE) AS iv,
    CAST(json_extract_string(msg, '$.open_interest') AS DOUBLE) AS oi
FROM read_parquet('{URI}/deribit/option_summary/year=2026/month=05/day=04/**/*.parquet',
                  hive_partitioning=true)
WHERE contract LIKE 'BTC-5MAY26-%'
ORDER BY contract
LIMIT 6
"""
_print_table(conn.execute(q))
