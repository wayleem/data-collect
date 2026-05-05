"""Kalshi request signer.

Kalshi auth scheme (api.elections.kalshi.com): every request carries

    KALSHI-ACCESS-KEY: <api key id>
    KALSHI-ACCESS-TIMESTAMP: <unix epoch milliseconds>
    KALSHI-ACCESS-SIGNATURE: base64(SIG(timestamp + METHOD + PATH))

The signature uses the API key's private key. Both RSA-PSS-SHA256 (with
salt length = digest length) and Ed25519 keys are accepted by Kalshi —
this signer auto-detects which the user provided.
"""
from __future__ import annotations

import base64
import time
from pathlib import Path
from typing import Union

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa

PrivateKey = Union[rsa.RSAPrivateKey, ed25519.Ed25519PrivateKey]


class KalshiSigner:
    def __init__(self, key_id: str, private_key_path: Path) -> None:
        if not key_id:
            raise ValueError("KALSHI key_id must be set")
        path = Path(private_key_path)
        if not path.exists():
            raise FileNotFoundError(f"Kalshi private key not found at {path}")
        loaded = serialization.load_pem_private_key(path.read_bytes(), password=None)
        if not isinstance(loaded, (rsa.RSAPrivateKey, ed25519.Ed25519PrivateKey)):
            raise ValueError(
                f"Unsupported Kalshi key type: {type(loaded).__name__}"
            )
        self.key_id: str = key_id
        self._key: PrivateKey = loaded

    def sign(self, method: str, path: str) -> dict[str, str]:
        timestamp = str(int(time.time() * 1000))
        message = f"{timestamp}{method.upper()}{path}".encode("utf-8")
        if isinstance(self._key, rsa.RSAPrivateKey):
            sig = self._key.sign(
                message,
                padding.PSS(
                    mgf=padding.MGF1(hashes.SHA256()),
                    salt_length=padding.PSS.DIGEST_LENGTH,
                ),
                hashes.SHA256(),
            )
        else:  # Ed25519
            sig = self._key.sign(message)
        return {
            "KALSHI-ACCESS-KEY": self.key_id,
            "KALSHI-ACCESS-TIMESTAMP": timestamp,
            "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode("ascii"),
        }
