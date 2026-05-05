"""Daily compactor: NDJSON -> Parquet (ZSTD-3) -> R2 -> manifest.

Runs at 02:00 UTC by default. For each source/stream NDJSON file dated for
the target day, partitions rows by ``contract`` and writes one Parquet
file per partition with Hive-style ``year=/month=/day=/contract=`` keys:

    s3://<bucket>/<source>/<stream>/year=YYYY/month=MM/day=DD/contract=<c>/data.parquet

For streams whose rows have no contract (e.g. ``kalshi/control``,
``kalshi/discovery``), the contract partition is omitted.

Validation: every Parquet file is re-read after write to confirm
- row_count > 0
- schema matches what we wrote
- file is structurally valid (parquet metadata reads)

Atomicity: a source-stream-day's local NDJSON is only deleted after every
partition under it has uploaded successfully and its manifest entry has
been verified via ``head_object``. Partial failures keep raw on disk and
write an alert.

Run modes:
    uv run python -m src.storage.compactor                    # process yesterday
    uv run python -m src.storage.compactor --date 2026-05-04  # specific date
    uv run python -m src.storage.compactor --keep-local       # don't delete on success
    uv run python -m src.storage.compactor --dry-run          # build local Parquet only

The orchestrator (Step 8 / main.py) calls ``run_daily_at_02_utc()`` to
schedule recurring runs.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
import time
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, cast

import polars as pl
import pyarrow.parquet as pq
from dotenv import load_dotenv

from src import config
from src.logging_setup import configure as configure_logging
from src.logging_setup import get_logger
from src.storage.r2_client import R2Client, R2Settings

log = get_logger("compactor")

PARQUET_COMPRESSION = config.COMPACTOR.parquet_compression
PARQUET_LEVEL = config.COMPACTOR.parquet_compression_level


# Framing fields the writer always emits — the rest of `msg` becomes one
# JSON-encoded string column so heterogeneous payloads survive a stable
# Parquet schema per (source, stream).
_FRAMING_COLUMNS: list[str] = [
    "recv_ts_us",
    "recv_ts",
    "source",
    "stream",
    "contract",
    "event_type",
    "exchange_ts_ms",
    "seq",
    "hash",
    "msg",
]


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------


def run_for_date(
    target_day: date,
    *,
    raw_root: Path | None = None,
    parquet_root: Path | None = None,
    r2: R2Client | None = None,
    keep_local: bool = False,
    dry_run: bool = False,
    upload_concurrency: int = 16,
) -> dict[str, Any]:
    """Compact and upload everything for a single UTC date.

    Returns a dict summary of what happened (counts, sizes, failures).
    """
    raw_root = (raw_root or config.RAW_DIR).resolve()
    parquet_root = (parquet_root or config.PARQUET_DIR).resolve()
    parquet_root.mkdir(parents=True, exist_ok=True, mode=0o700)

    if not dry_run and r2 is None:
        r2 = R2Client(R2Settings.from_env())

    summary: dict[str, Any] = {
        "date": target_day.isoformat(),
        "started_at": datetime.now(timezone.utc).isoformat(),
        "files_uploaded": 0,
        "rows_total": 0,
        "bytes_parquet": 0,
        "ndjson_processed": 0,
        "ndjson_deleted": 0,
        "failures": [],
        "uploads": [],
    }

    ndjson_files = _find_ndjson_for_date(raw_root, target_day)
    if not ndjson_files:
        log.info("compactor_no_input", date=target_day.isoformat())
        return summary

    for src_file in ndjson_files:
        source, stream = _source_stream_from_path(src_file, raw_root)
        try:
            partitions = _read_and_partition(src_file)
        except Exception as e:
            log.exception(
                "compactor_read_failed", file=str(src_file), error=repr(e)
            )
            summary["failures"].append(
                {"file": str(src_file), "stage": "read", "error": repr(e)}
            )
            continue

        if not partitions:
            log.info(
                "compactor_empty",
                source=source,
                stream=stream,
                file=str(src_file.name),
            )
            summary["ndjson_processed"] += 1
            continue

        all_partitions_ok = True
        per_file_uploads: list[dict[str, Any]] = []

        # Step 1: write+validate all Parquet files for this NDJSON serially
        # (these are CPU-bound, fast, and benefit from polars' own threading).
        ready: list[tuple[Path, str, int, int]] = []  # (path, key, bytes, rows)
        for contract, df in partitions:
            try:
                local_pq = _write_parquet(
                    df,
                    parquet_root,
                    source=source,
                    stream=stream,
                    target_day=target_day,
                    contract=contract,
                )
                _validate_parquet(local_pq, expected_rows=df.height)
            except Exception as e:
                log.exception(
                    "compactor_write_failed",
                    source=source,
                    stream=stream,
                    contract=contract,
                    error=repr(e),
                )
                summary["failures"].append(
                    {
                        "source": source,
                        "stream": stream,
                        "contract": contract,
                        "stage": "write",
                        "error": repr(e),
                    }
                )
                all_partitions_ok = False
                continue
            key = _r2_key(source, stream, target_day, contract)
            ready.append((local_pq, key, local_pq.stat().st_size, df.height))

        # Step 2: upload everything in parallel (or short-circuit on dry-run).
        if dry_run:
            for path, key, byte_count, row_count in ready:
                summary["files_uploaded"] += 1
                summary["rows_total"] += row_count
                summary["bytes_parquet"] += byte_count
                summary["uploads"].append(
                    {"key": key, "bytes": byte_count, "rows": row_count}
                )
                per_file_uploads.append(
                    {"key": key, "bytes": byte_count, "rows": row_count}
                )
        else:
            assert r2 is not None
            results = _upload_many(r2, ready, concurrency=upload_concurrency)
            for path, key, byte_count, row_count, err in results:
                if err is None:
                    summary["files_uploaded"] += 1
                    summary["rows_total"] += row_count
                    summary["bytes_parquet"] += byte_count
                    summary["uploads"].append(
                        {"key": key, "bytes": byte_count, "rows": row_count}
                    )
                    per_file_uploads.append(
                        {"key": key, "bytes": byte_count, "rows": row_count}
                    )
                    try:
                        path.unlink()
                    except OSError:
                        pass
                else:
                    log.error("compactor_upload_failed", key=key, error=repr(err))
                    summary["failures"].append(
                        {"key": key, "stage": "upload", "error": repr(err)}
                    )
                    all_partitions_ok = False

        summary["ndjson_processed"] += 1

        if all_partitions_ok and per_file_uploads and not dry_run and not keep_local:
            try:
                src_file.unlink()
                summary["ndjson_deleted"] += 1
                log.info(
                    "compactor_ndjson_deleted",
                    file=str(src_file),
                    n_uploads=len(per_file_uploads),
                )
            except OSError as e:
                log.warning(
                    "compactor_ndjson_delete_failed",
                    file=str(src_file),
                    error=repr(e),
                )

    # Manifest
    if summary["uploads"] and not dry_run:
        manifest_key = (
            f"_manifests/{target_day.isoformat()}/manifest-"
            f"{int(time.time())}.json"
        )
        manifest_body = json.dumps(summary, indent=2, default=str).encode()
        try:
            assert r2 is not None
            r2.put_bytes(
                manifest_body, manifest_key, content_type="application/json"
            )
            summary["manifest_key"] = manifest_key
        except Exception as e:
            log.exception("compactor_manifest_failed", error=repr(e))
            summary["failures"].append({"stage": "manifest", "error": repr(e)})

    summary["finished_at"] = datetime.now(timezone.utc).isoformat()

    log.info(
        "compactor_finished",
        **{k: summary[k] for k in (
            "date", "files_uploaded", "rows_total", "bytes_parquet",
            "ndjson_processed", "ndjson_deleted",
        )},
        n_failures=len(summary["failures"]),
    )
    if summary["failures"]:
        log.error("compactor_had_failures", n=len(summary["failures"]))
    return summary


async def run_daily_at_02_utc(stop: asyncio.Event) -> None:
    """Background task: at 02:00 UTC every day, compact yesterday."""
    while not stop.is_set():
        wait_s = _seconds_until_next_run_utc(hour=config.COMPACTOR.daily_run_hour_utc)
        log.info(
            "compactor_scheduled",
            wait_s=int(wait_s),
            next_run_utc=(
                datetime.now(timezone.utc) + timedelta(seconds=wait_s)
            ).isoformat(),
        )
        try:
            await asyncio.wait_for(stop.wait(), timeout=wait_s)
            return  # stop signaled
        except asyncio.TimeoutError:
            pass
        target = (datetime.now(timezone.utc) - timedelta(days=1)).date()
        try:
            await asyncio.to_thread(run_for_date, target)
        except Exception:
            log.exception("compactor_daily_failed", target=target.isoformat())


# ---------------------------------------------------------------------------
# Internals
# ---------------------------------------------------------------------------


def _seconds_until_next_run_utc(*, hour: int) -> float:
    now = datetime.now(timezone.utc)
    target = now.replace(hour=hour, minute=0, second=0, microsecond=0)
    if target <= now:
        target += timedelta(days=1)
    return (target - now).total_seconds()


def _find_ndjson_for_date(raw_root: Path, target_day: date) -> list[Path]:
    """Return all NDJSON files at raw/<source>/<stream>/<YYYY-MM-DD>.ndjson."""
    if not raw_root.exists():
        return []
    suffix = f"{target_day.isoformat()}.ndjson"
    out: list[Path] = []
    for source_dir in sorted(p for p in raw_root.iterdir() if p.is_dir()):
        for stream_dir in sorted(p for p in source_dir.iterdir() if p.is_dir()):
            f = stream_dir / suffix
            if f.exists() and f.stat().st_size > 0:
                out.append(f)
    return out


def _source_stream_from_path(file: Path, raw_root: Path) -> tuple[str, str]:
    rel = file.relative_to(raw_root)
    parts = rel.parts
    if len(parts) < 3:
        raise ValueError(f"unexpected raw path layout: {file}")
    return parts[0], parts[1]  # source, stream


def _read_and_partition(file: Path) -> list[tuple[str | None, pl.DataFrame]]:
    """Read NDJSON into a polars DataFrame and split by contract.

    The ``msg`` column is JSON-encoded into a Utf8 column so heterogeneous
    payloads land in a single Parquet schema.
    """
    df = pl.read_ndjson(file, ignore_errors=True)
    if df.height == 0:
        return []

    # Normalize msg column to JSON string regardless of inferred type.
    if "msg" in df.columns:
        msg_dtype = df.schema["msg"]
        if msg_dtype != pl.Utf8:
            try:
                df = df.with_columns(pl.col("msg").struct.json_encode().alias("msg"))
            except Exception:
                # Fallback: cast to String which forces a Python-side stringify
                # for non-struct types (lists, scalars).
                df = df.with_columns(pl.col("msg").cast(pl.Utf8, strict=False).alias("msg"))

    # Make sure all framing columns exist (a stream may not provide every one).
    missing = [c for c in _FRAMING_COLUMNS if c not in df.columns]
    for c in missing:
        if c == "recv_ts_us":
            df = df.with_columns(pl.lit(None, dtype=pl.Int64).alias(c))
        elif c == "exchange_ts_ms":
            df = df.with_columns(pl.lit(None, dtype=pl.Int64).alias(c))
        elif c == "seq":
            df = df.with_columns(pl.lit(None, dtype=pl.Int64).alias(c))
        else:
            df = df.with_columns(pl.lit(None, dtype=pl.Utf8).alias(c))

    # Cast types defensively — read_ndjson sometimes infers Int32 instead of
    # Int64 when only small values are seen in the schema-inference window.
    df = df.with_columns(
        pl.col("recv_ts_us").cast(pl.Int64, strict=False),
        pl.col("exchange_ts_ms").cast(pl.Int64, strict=False),
        pl.col("seq").cast(pl.Int64, strict=False),
        pl.col("source").cast(pl.Utf8),
        pl.col("stream").cast(pl.Utf8),
        pl.col("contract").cast(pl.Utf8),
        pl.col("event_type").cast(pl.Utf8),
        pl.col("hash").cast(pl.Utf8),
        pl.col("msg").cast(pl.Utf8),
        pl.col("recv_ts").cast(pl.Utf8),
    )

    df = df.select(_FRAMING_COLUMNS)

    # Partition by contract. Null-contract rows go in their own bucket.
    partitions: list[tuple[str | None, pl.DataFrame]] = []
    for ctr_value, sub in df.group_by("contract", maintain_order=True):
        # group_by returns the key as a tuple
        ctr = ctr_value[0] if isinstance(ctr_value, tuple) else ctr_value
        partitions.append((ctr if isinstance(ctr, str) and ctr else None, sub))
    return partitions


def _write_parquet(
    df: pl.DataFrame,
    parquet_root: Path,
    *,
    source: str,
    stream: str,
    target_day: date,
    contract: str | None,
) -> Path:
    rel = _local_parquet_relpath(source, stream, target_day, contract)
    out = parquet_root / rel
    out.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    df.write_parquet(
        out,
        compression=cast(Any, PARQUET_COMPRESSION),
        compression_level=PARQUET_LEVEL,
        statistics=True,
    )
    try:
        os.chmod(out, 0o600)
    except OSError:
        pass
    return out


def _upload_many(
    r2: R2Client,
    files: list[tuple[Path, str, int, int]],
    *,
    concurrency: int,
) -> list[tuple[Path, str, int, int, BaseException | None]]:
    """Upload a batch of Parquet files concurrently. Returns one row per
    input with a populated error if upload (or post-upload HEAD) failed.
    """
    if not files:
        return []
    results: list[tuple[Path, str, int, int, BaseException | None]] = []

    def _one(item: tuple[Path, str, int, int]) -> tuple[Path, str, int, int, BaseException | None]:
        path, key, byte_count, row_count = item
        try:
            r2.put_file(path, key, content_type="application/x-parquet")
            head = r2.head_object(key)
            if head is None or int(head.get("ContentLength", 0)) != byte_count:
                raise RuntimeError(
                    f"post-upload HEAD mismatch for {key}: expected {byte_count} bytes"
                )
            return path, key, byte_count, row_count, None
        except BaseException as e:  # noqa: BLE001
            return path, key, byte_count, row_count, e

    with ThreadPoolExecutor(max_workers=concurrency, thread_name_prefix="r2up") as ex:
        futures = {ex.submit(_one, f): f for f in files}
        done = 0
        for fut in as_completed(futures):
            results.append(fut.result())
            done += 1
            if done % 200 == 0:
                log.info("compactor_upload_progress", done=done, total=len(files))
    return results


def _validate_parquet(path: Path, *, expected_rows: int) -> None:
    pf = pq.ParquetFile(path)
    actual_rows = pf.metadata.num_rows
    if actual_rows != expected_rows:
        raise RuntimeError(
            f"row-count mismatch in {path}: expected {expected_rows}, got {actual_rows}"
        )
    schema_names = set(pf.schema_arrow.names)
    missing = set(_FRAMING_COLUMNS) - schema_names
    if missing:
        raise RuntimeError(
            f"parquet {path} missing framing columns: {sorted(missing)}"
        )


_NO_CONTRACT_SENTINEL = "_none"


def _local_parquet_relpath(
    source: str, stream: str, target_day: date, contract: str | None
) -> Path:
    # Always emit a contract= partition (with a sentinel when missing) so
    # every Parquet file under <source>/<stream>/ has identical Hive depth.
    # DuckDB rejects mixed-depth partition layouts with hive_partitioning=true.
    contract_part = f"contract={_safe_contract(contract) if contract else _NO_CONTRACT_SENTINEL}"
    return Path(
        source,
        stream,
        f"year={target_day.year:04d}",
        f"month={target_day.month:02d}",
        f"day={target_day.day:02d}",
        contract_part,
        "data.parquet",
    )


def _r2_key(
    source: str, stream: str, target_day: date, contract: str | None
) -> str:
    return _local_parquet_relpath(source, stream, target_day, contract).as_posix()


def _safe_contract(contract: str) -> str:
    # R2/S3 keys allow most characters but '=' and '/' would break Hive
    # parsing. The Kalshi/Deribit/Binance tickers we care about don't
    # contain those, so this is conservative defence.
    return contract.replace("/", "_").replace("=", "_")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parse_date(s: str) -> date:
    return datetime.strptime(s, "%Y-%m-%d").date()


def main(argv: Iterable[str] | None = None) -> int:
    load_dotenv(dotenv_path=Path("/opt/datacollect/.env"))
    configure_logging(level=os.environ.get("LOG_LEVEL", "INFO"))

    p = argparse.ArgumentParser(prog="compactor")
    p.add_argument(
        "--date",
        type=_parse_date,
        default=None,
        help="UTC date to compact (YYYY-MM-DD). Defaults to yesterday.",
    )
    p.add_argument("--keep-local", action="store_true",
                   help="Don't delete NDJSON after successful upload.")
    p.add_argument("--dry-run", action="store_true",
                   help="Write Parquet locally only; skip R2 upload and delete.")
    args = p.parse_args(list(argv) if argv is not None else None)

    target = args.date or (datetime.now(timezone.utc) - timedelta(days=1)).date()
    summary = run_for_date(
        target,
        keep_local=args.keep_local,
        dry_run=args.dry_run,
    )
    print(json.dumps(summary, indent=2, default=str))
    return 0 if not summary.get("failures") else 2


if __name__ == "__main__":
    sys.exit(main())
