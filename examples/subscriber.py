#!/usr/bin/env python3
"""A tiny webhook subscriber.

On startup it registers itself with the webhook delivery service as an endpoint
subscribed to ``user.*``, then runs an HTTP server that receives the delivered
webhooks, verifies the HMAC signature, and prints them.

Dependency-free (stdlib only). Run on the host with plain ``python3``.

    python3 examples/subscriber.py
    python3 examples/subscriber.py --patterns 'user.*' 'orders.#' --port 9000

When the service runs in Docker (``docker compose up``), the delivery worker
reaches back to this host process via ``host.docker.internal`` — which is why
the URL we *register* defaults to that host name, while we *listen* on 0.0.0.0.
Override with --public-url if your networking differs.
"""
import argparse
import hashlib
import hmac
import json
import os
import secrets
import time
import urllib.request
import urllib.error
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# Shared module-level state the request handler reads.
SECRET = ""
MAX_SKEW_S = 300
_count = 0


def verify(secret: str, body: bytes, header: str, max_skew_s: int = 300) -> tuple[bool, str]:
    """Recompute the HMAC the way the service signs it (see core/signing.py)."""
    if not header:
        return False, "missing signature header"
    try:
        parts = dict(kv.split("=", 1) for kv in header.split(","))
        ts = int(parts["t"])
        sig = parts["v1"]
    except (ValueError, KeyError):
        return False, "malformed signature header"
    if abs(int(time.time()) - ts) > max_skew_s:
        return False, "timestamp outside replay window"
    expected = hmac.new(secret.encode(), f"{ts}.".encode() + body, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected, sig):
        return False, "signature mismatch"
    return True, "ok"


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):          # silence default access logging
        pass

    def do_GET(self):
        # Liveness, handy for sanity-checking the listener.
        self._respond(200, {"status": "ok"})

    def do_POST(self):
        global _count
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        webhook_id = self.headers.get("Webhook-Id", "")
        signature = self.headers.get("Webhook-Signature", "")

        ok, reason = verify(SECRET, body, signature, MAX_SKEW_S)
        _count += 1
        try:
            payload = json.loads(body or b"null")
        except json.JSONDecodeError:
            payload = body.decode("utf-8", "replace")

        mark = "✓ verified" if ok else f"✗ REJECTED ({reason})"
        print(f"\n[{_count}] webhook received  {mark}")
        print(f"      Webhook-Id: {webhook_id}")
        print(f"      payload:    {json.dumps(payload)}")

        if ok:
            # 2xx => the service marks this delivery 'succeeded'.
            self._respond(200, {"received": True, "webhook_id": webhook_id})
        else:
            # Non-2xx => the service records a failure and will retry.
            self._respond(401, {"received": False, "error": reason})

    def _respond(self, code: int, obj: dict):
        data = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def register(service_url: str, public_url: str, secret: str, tenant_id: str,
             patterns: list[str]) -> tuple[str, bool]:
    body = json.dumps({
        "tenant_id": tenant_id,
        "url": public_url,
        "secret": secret,
        "patterns": patterns,
    }).encode()
    req = urllib.request.Request(
        f"{service_url.rstrip('/')}/v1/endpoints",
        data=body, method="POST",
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=10) as r:
        resp = json.loads(r.read())
    return resp["endpoint_id"], bool(resp.get("duplicate"))


def main():
    global SECRET, MAX_SKEW_S
    ap = argparse.ArgumentParser(description="Self-registering webhook subscriber.")
    ap.add_argument("--service", default=os.environ.get("SERVICE_URL", "http://localhost:8000"),
                    help="Webhook service base URL (default: http://localhost:8000)")
    ap.add_argument("--port", type=int, default=int(os.environ.get("LISTEN_PORT", "9000")),
                    help="Local port to listen on (default: 9000)")
    ap.add_argument("--public-url", default=os.environ.get("PUBLIC_URL"),
                    help="URL the delivery worker uses to reach us "
                         "(default: http://host.docker.internal:<port>/webhook)")
    ap.add_argument("--patterns", nargs="+", default=["user.*"],
                    help="Subscription patterns (default: user.*)")
    ap.add_argument("--secret", default=os.environ.get("WEBHOOK_SECRET") or secrets.token_hex(16),
                    help="Shared HMAC secret (default: random per run)")
    ap.add_argument("--tenant-id", default="00000000-0000-0000-0000-000000000001")
    args = ap.parse_args()

    SECRET = args.secret
    public_url = args.public_url or f"http://host.docker.internal:{args.port}/webhook"

    print(f"Registering with {args.service} for patterns {args.patterns} ...")
    try:
        endpoint_id, duplicate = register(
            args.service, public_url, args.secret, args.tenant_id, args.patterns)
    except urllib.error.URLError as e:
        raise SystemExit(f"could not register with {args.service}: {e}")
    print(f"  endpoint_id = {endpoint_id}  ({'reused existing' if duplicate else 'newly created'})")
    print(f"  callback    = {public_url}")
    print(f"  secret      = {args.secret}")

    server = ThreadingHTTPServer(("0.0.0.0", args.port), Handler)
    print(f"\nListening on 0.0.0.0:{args.port} — waiting for {args.patterns} events. Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nbye")


if __name__ == "__main__":
    main()
