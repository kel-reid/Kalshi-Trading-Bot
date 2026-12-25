"""
Polymarket US API Authentication Helper (Ed25519).

Generates authenticated request headers for Polymarket US (api.polymarket.us)
REST endpoints and private WebSocket handshakes using Ed25519 cryptographic signing.

Headers:
- X-PM-Access-Key: API Key ID (POLYMARKET_KEY_ID)
- X-PM-Timestamp: Current UTC epoch timestamp in milliseconds
- X-PM-Signature: Base64-encoded Ed25519 signature over "{timestamp}{METHOD}{path}"
"""

from __future__ import annotations

import base64
import binascii
import os
import time
from typing import Callable, Dict, Optional
from urllib.parse import urlsplit

from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import load_pem_private_key


def load_ed25519_private_key(secret_key: str) -> Ed25519PrivateKey:
    """
    Loads an Ed25519PrivateKey from a PEM string, base64-encoded 32/64-byte key,
    or hex-encoded 32/64-byte key.
    """
    if not isinstance(secret_key, str) or not secret_key.strip():
        raise ValueError("Polymarket US secret_key must be a non-empty string.")

    raw = secret_key.strip()

    # 1. PEM format
    if "BEGIN" in raw and "PRIVATE KEY" in raw:
        key = load_pem_private_key(raw.encode("utf-8"), password=None)
        if not isinstance(key, Ed25519PrivateKey):
            raise ValueError(f"Expected Ed25519 private key, got {type(key).__name__}.")
        return key

    # 2. Hex format (64 hex chars = 32 bytes seed, 128 hex chars = 64 bytes keypair)
    hex_candidate = raw[2:] if raw.lower().startswith("0x") else raw
    if len(hex_candidate) in (64, 128):
        try:
            key_bytes = bytes.fromhex(hex_candidate)
            return Ed25519PrivateKey.from_private_bytes(key_bytes[:32])
        except ValueError:
            pass

    # 3. Base64 format (standard or urlsafe, with or without padding)
    padded = raw + ("=" * ((4 - len(raw) % 4) % 4))
    for decoder in (base64.b64decode, base64.urlsafe_b64decode):
        try:
            decoded = decoder(padded.encode("ascii"))
        except (binascii.Error, ValueError, UnicodeEncodeError):
            continue
        if len(decoded) in (32, 64):
            return Ed25519PrivateKey.from_private_bytes(decoded[:32])

    raise ValueError(
        "Invalid Ed25519 secret_key format. Expected PEM, 32/64-byte base64, or 32/64-byte hex."
    )


def _normalize_sign_path(path: str) -> str:
    """Strips query parameters and validates leading slash for signature construction."""
    if not isinstance(path, str) or not path.strip():
        raise ValueError("Request path must be a non-empty string.")
    parsed = urlsplit(path.strip())
    clean_path = parsed.path
    if not clean_path.startswith("/"):
        raise ValueError(f"Request path must start with '/': {path!r}")
    return clean_path


class PolymarketUSAuth:
    """Thread-safe Ed25519 signer for Polymarket US REST and WebSocket requests."""

    def __init__(
        self,
        key_id: Optional[str] = None,
        secret_key: Optional[str] = None,
        clock_ms: Optional[Callable[[], int]] = None,
    ) -> None:
        resolved_key_id = (key_id if key_id is not None else os.getenv("POLYMARKET_KEY_ID", "")).strip()
        resolved_secret = secret_key if secret_key is not None else os.getenv("POLYMARKET_SECRET_KEY", "")

        if not resolved_key_id:
            raise ValueError("POLYMARKET_KEY_ID is required for Polymarket US authentication.")

        self.key_id: str = resolved_key_id
        self._private_key: Ed25519PrivateKey = load_ed25519_private_key(resolved_secret)
        self._clock_ms: Callable[[], int] = clock_ms or (lambda: int(time.time() * 1000))

    def build_headers(
        self,
        method: str,
        path: str,
        timestamp_ms: Optional[int] = None,
    ) -> Dict[str, str]:
        """
        Generates Polymarket US Ed25519 authentication headers.

        Signature payload: "{timestamp_ms}{METHOD}{clean_path}"
        """
        if not isinstance(method, str) or not method.strip():
            raise ValueError("HTTP method must be a non-empty string.")
        norm_method = method.strip().upper()
        sign_path = _normalize_sign_path(path)

        ts_ms = int(timestamp_ms) if timestamp_ms is not None else int(self._clock_ms())
        if ts_ms <= 0:
            raise ValueError(f"timestamp_ms must be positive, got {ts_ms}")

        ts_str = str(ts_ms)
        payload = f"{ts_str}{norm_method}{sign_path}".encode("utf-8")
        sig_bytes = self._private_key.sign(payload)
        sig_b64 = base64.b64encode(sig_bytes).decode("ascii")

        return {
            "X-PM-Access-Key": self.key_id,
            "X-PM-Timestamp": ts_str,
            "X-PM-Signature": sig_b64,
        }


def get_polymarket_us_auth_headers(
    method: str,
    path: str,
    key_id: Optional[str] = None,
    secret_key: Optional[str] = None,
    timestamp_ms: Optional[int] = None,
) -> Dict[str, str]:
    """Convenience wrapper to generate Ed25519 headers for a single Polymarket US request."""
    signer = PolymarketUSAuth(key_id=key_id, secret_key=secret_key)
    return signer.build_headers(method=method, path=path, timestamp_ms=timestamp_ms)
