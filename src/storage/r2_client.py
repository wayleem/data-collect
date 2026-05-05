"""Cloudflare R2 client wrapper around boto3.

R2 is S3-compatible. We pin signature_version=s3v4 and region="auto" per
Cloudflare's recommendation. Credentials come from the .env file:

    R2_ACCOUNT_ID=...
    R2_ACCESS_KEY_ID=...
    R2_SECRET_ACCESS_KEY=...
    R2_BUCKET=kalshi-datacollect
    R2_ENDPOINT=https://<account-id>.r2.cloudflarestorage.com

Public surface:
    R2Client.from_env()        -> client wired from env vars
    client.put_file(...)       -> upload a local file (with content hash)
    client.get_object(...)     -> stream an object into a local path
    client.head_object(...)    -> existence + metadata
    client.delete_object(...)  -> remove an object
    client.list_prefix(...)    -> iterate keys under a prefix

All public methods retry transient errors with exponential backoff up to
``max_retries`` (default 5). Non-retryable errors (auth failure, bucket
missing) raise immediately so misconfiguration is loud.

Run as a CLI to verify a credential round-trip:
    uv run python -m src.storage.r2_client test
"""
from __future__ import annotations

import argparse
import hashlib
import io
import os
import random
import sys
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import boto3
from botocore.client import BaseClient
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from dotenv import load_dotenv

from src.logging_setup import configure as configure_logging
from src.logging_setup import get_logger

log = get_logger("r2_client")

# Errors that justify a retry. Anything else is a programming/config bug.
_RETRYABLE_CODES = frozenset({
    "InternalError",
    "ServiceUnavailable",
    "SlowDown",
    "RequestTimeout",
    "RequestTimeoutException",
    "ThrottlingException",
    "Throttling",
    "503",
    "500",
})


def _is_retryable(err: BaseException) -> bool:
    if isinstance(err, ClientError):
        code = err.response.get("Error", {}).get("Code", "")
        status = str(err.response.get("ResponseMetadata", {}).get("HTTPStatusCode", ""))
        return code in _RETRYABLE_CODES or status in _RETRYABLE_CODES
    if isinstance(err, BotoCoreError):
        return True
    return False


@dataclass(frozen=True)
class R2Settings:
    account_id: str
    access_key_id: str
    secret_access_key: str
    bucket: str
    endpoint: str

    @classmethod
    def from_env(cls) -> "R2Settings":
        missing: list[str] = []

        def need(name: str) -> str:
            v = os.environ.get(name, "").strip()
            if not v:
                missing.append(name)
            return v

        account_id = need("R2_ACCOUNT_ID")
        access_key_id = need("R2_ACCESS_KEY_ID")
        secret_access_key = need("R2_SECRET_ACCESS_KEY")
        bucket = need("R2_BUCKET")
        endpoint = os.environ.get(
            "R2_ENDPOINT",
            f"https://{account_id}.r2.cloudflarestorage.com" if account_id else "",
        ).strip()
        if not endpoint:
            missing.append("R2_ENDPOINT")

        if missing:
            raise RuntimeError(
                "Missing required R2 env vars: " + ", ".join(missing)
            )
        return cls(
            account_id=account_id,
            access_key_id=access_key_id,
            secret_access_key=secret_access_key,
            bucket=bucket,
            endpoint=endpoint,
        )


class R2Client:
    """Thin retry/log wrapper over a boto3 S3 client pointed at R2."""

    def __init__(self, settings: R2Settings, *, max_retries: int = 5) -> None:
        self.settings = settings
        self.max_retries = max_retries
        # boto3 has its own retry layer; we set adaptive mode for backoff and
        # then add our own retries on top because some R2 errors don't surface
        # to boto3's retry classifier.
        cfg = Config(
            region_name="auto",
            signature_version="s3v4",
            retries={"max_attempts": 3, "mode": "adaptive"},
            s3={"addressing_style": "path"},
            connect_timeout=10,
            read_timeout=60,
            # Sized for parallel compactor uploads (16 workers).
            max_pool_connections=32,
        )
        self._s3: BaseClient = boto3.client(
            "s3",
            endpoint_url=settings.endpoint,
            aws_access_key_id=settings.access_key_id,
            aws_secret_access_key=settings.secret_access_key,
            config=cfg,
        )

    # ------------------------------------------------------------------
    # Internal: retry helper
    # ------------------------------------------------------------------

    def _with_retries(self, op: str, fn: Any, *args: Any, **kwargs: Any) -> Any:
        # Logs retry attempts but lets the caller decide whether a terminal
        # failure is actually an error (e.g. HEAD 404 is normal control flow).
        attempt = 0
        while True:
            try:
                return fn(*args, **kwargs)
            except Exception as e:  # noqa: BLE001 — we re-raise non-retryable
                if attempt >= self.max_retries or not _is_retryable(e):
                    raise
                sleep = min(60.0, (2**attempt)) * random.random()
                log.warning(
                    "r2_op_retry",
                    op=op,
                    attempt=attempt,
                    sleep_s=round(sleep, 3),
                    error=repr(e),
                )
                time.sleep(sleep)
                attempt += 1

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def put_file(
        self,
        local_path: Path,
        key: str,
        *,
        content_type: str | None = None,
        extra_metadata: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Upload a file. Computes SHA-256 and attaches it as user metadata so
        the compactor can verify integrity later."""
        local_path = Path(local_path)
        size = local_path.stat().st_size
        sha = _sha256_file(local_path)

        meta: dict[str, str] = {"sha256": sha}
        if extra_metadata:
            meta.update(extra_metadata)

        kwargs: dict[str, Any] = {
            "Bucket": self.settings.bucket,
            "Key": key,
            "Metadata": meta,
        }
        if content_type:
            kwargs["ContentType"] = content_type

        log.info("r2_put_start", key=key, bytes=size, sha256=sha[:12])
        with local_path.open("rb") as f:
            self._with_retries("put_object", self._s3.put_object, Body=f, **kwargs)
        log.info("r2_put_ok", key=key, bytes=size)
        return {"key": key, "bytes": size, "sha256": sha}

    def put_bytes(
        self,
        data: bytes,
        key: str,
        *,
        content_type: str | None = None,
        extra_metadata: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        sha = hashlib.sha256(data).hexdigest()
        meta: dict[str, str] = {"sha256": sha}
        if extra_metadata:
            meta.update(extra_metadata)

        kwargs: dict[str, Any] = {
            "Bucket": self.settings.bucket,
            "Key": key,
            "Body": io.BytesIO(data),
            "Metadata": meta,
        }
        if content_type:
            kwargs["ContentType"] = content_type

        self._with_retries("put_object", self._s3.put_object, **kwargs)
        log.info("r2_put_ok", key=key, bytes=len(data))
        return {"key": key, "bytes": len(data), "sha256": sha}

    def get_object(self, key: str, dest: Path) -> Path:
        dest = Path(dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        log.info("r2_get_start", key=key, dest=str(dest))

        def _do() -> None:
            with dest.open("wb") as f:
                self._s3.download_fileobj(self.settings.bucket, key, f)

        self._with_retries("get_object", _do)
        log.info("r2_get_ok", key=key, bytes=dest.stat().st_size)
        return dest

    def head_object(self, key: str) -> dict[str, Any] | None:
        try:
            return self._with_retries(
                "head_object",
                self._s3.head_object,
                Bucket=self.settings.bucket,
                Key=key,
            )
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in {"404", "NoSuchKey", "NotFound"}:
                return None
            raise

    def delete_object(self, key: str) -> None:
        self._with_retries(
            "delete_object",
            self._s3.delete_object,
            Bucket=self.settings.bucket,
            Key=key,
        )
        log.info("r2_delete_ok", key=key)

    def list_prefix(self, prefix: str) -> Iterator[dict[str, Any]]:
        token: str | None = None
        while True:
            kwargs: dict[str, Any] = {"Bucket": self.settings.bucket, "Prefix": prefix}
            if token:
                kwargs["ContinuationToken"] = token
            resp = self._with_retries("list_objects_v2", self._s3.list_objects_v2, **kwargs)
            for obj in resp.get("Contents", []):
                yield obj
            if not resp.get("IsTruncated"):
                break
            token = resp.get("NextContinuationToken")


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def _sha256_file(path: Path, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for buf in iter(lambda: f.read(chunk), b""):
            h.update(buf)
    return h.hexdigest()


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def _cmd_test(args: argparse.Namespace) -> int:
    """End-to-end round trip: write a small object, head it, download it,
    compare bytes, then delete it."""
    settings = R2Settings.from_env()
    client = R2Client(settings)

    key = args.key or f"_healthcheck/roundtrip-{int(time.time())}.txt"
    payload = f"datacollect r2 round-trip test @ {time.time()}\n".encode()

    print(f"[1/5] PUT s3://{settings.bucket}/{key} ({len(payload)} B)")
    client.put_bytes(payload, key, content_type="text/plain")

    print(f"[2/5] HEAD s3://{settings.bucket}/{key}")
    head = client.head_object(key)
    if head is None:
        print("FAIL: HEAD returned None")
        return 1
    print(f"      content-length={head.get('ContentLength')} "
          f"sha256={head.get('Metadata', {}).get('sha256', '')[:12]}")

    print(f"[3/5] GET  s3://{settings.bucket}/{key}")
    dest = Path("/tmp/r2_roundtrip_download.bin")
    client.get_object(key, dest)
    got = dest.read_bytes()
    if got != payload:
        print(f"FAIL: payload mismatch (sent={len(payload)} got={len(got)})")
        return 1
    print("      bytes match")

    print(f"[4/5] DELETE s3://{settings.bucket}/{key}")
    client.delete_object(key)

    print(f"[5/5] HEAD (expect None)")
    if client.head_object(key) is not None:
        print("FAIL: object still present after delete")
        return 1

    dest.unlink(missing_ok=True)
    print("OK — R2 round trip succeeded.")
    return 0


def _cmd_ls(args: argparse.Namespace) -> int:
    settings = R2Settings.from_env()
    client = R2Client(settings)
    n = 0
    for obj in client.list_prefix(args.prefix or ""):
        print(f"{obj['Size']:>12}  {obj['Key']}")
        n += 1
        if args.limit and n >= args.limit:
            break
    print(f"-- {n} object(s)")
    return 0


def main(argv: list[str] | None = None) -> int:
    load_dotenv(dotenv_path=Path("/opt/datacollect/.env"))
    configure_logging(level=os.environ.get("LOG_LEVEL", "WARNING"))

    p = argparse.ArgumentParser(prog="r2_client")
    sub = p.add_subparsers(dest="cmd", required=True)

    t = sub.add_parser("test", help="round-trip a small object")
    t.add_argument("--key", default=None)
    t.set_defaults(func=_cmd_test)

    ls = sub.add_parser("ls", help="list objects under a prefix")
    ls.add_argument("prefix", nargs="?", default="")
    ls.add_argument("--limit", type=int, default=50)
    ls.set_defaults(func=_cmd_ls)

    ns = p.parse_args(argv)
    return int(ns.func(ns))


if __name__ == "__main__":
    sys.exit(main())
