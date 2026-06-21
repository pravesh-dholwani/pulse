"""HMAC payload signing.

The signature header is ``t=<unix_ts>,v1=<hex hmac-sha256>`` over
``"<ts>." + body``. The subscriber recomputes it with the shared secret and
rejects the request if ``|now - t|`` is too large (replay guard).
"""
import hmac
import hashlib
import time


def sign(secret: str, body: bytes, ts: int | None = None) -> str:
    ts = ts or int(time.time())
    mac = hmac.new(secret.encode(), f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
    return f"t={ts},v1={mac}"


def verify(secret: str, body: bytes, header: str, *, max_skew_s: int = 300) -> bool:
    """Reference verifier (mirrors what a subscriber would implement)."""
    try:
        parts = dict(kv.split("=", 1) for kv in header.split(","))
        ts = int(parts["t"])
        sig = parts["v1"]
    except (ValueError, KeyError):
        return False
    if abs(int(time.time()) - ts) > max_skew_s:
        return False
    expected = hmac.new(secret.encode(), f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, sig)
