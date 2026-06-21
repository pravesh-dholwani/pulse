import time

from core.signing import sign, verify


def test_sign_format():
    header = sign("secret", b'{"a":1}', ts=1000)
    assert header.startswith("t=1000,v1=")
    assert len(header.split("v1=")[1]) == 64  # sha256 hex


def test_sign_is_deterministic_for_fixed_ts():
    a = sign("secret", b"body", ts=42)
    b = sign("secret", b"body", ts=42)
    assert a == b


def test_sign_changes_with_secret_body_ts():
    base = sign("secret", b"body", ts=42)
    assert sign("other", b"body", ts=42) != base
    assert sign("secret", b"other", ts=42) != base
    assert sign("secret", b"body", ts=43) != base


def test_verify_roundtrip():
    body = b'{"hello":"world"}'
    header = sign("topsecret", body)
    assert verify("topsecret", body, header)


def test_verify_rejects_tampered_body():
    body = b'{"amount":100}'
    header = sign("topsecret", body)
    assert not verify("topsecret", b'{"amount":999}', header)


def test_verify_rejects_wrong_secret():
    body = b"payload"
    header = sign("topsecret", body)
    assert not verify("wrong", body, header)


def test_verify_rejects_stale_timestamp():
    body = b"payload"
    old = int(time.time()) - 10_000
    header = sign("topsecret", body, ts=old)
    assert not verify("topsecret", body, header, max_skew_s=300)


def test_verify_rejects_malformed_header():
    assert not verify("s", b"x", "garbage")
    assert not verify("s", b"x", "t=abc,v1=def")
