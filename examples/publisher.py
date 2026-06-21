#!/usr/bin/env python3
"""A tiny event publisher — pushes events into the webhook delivery service.

Dependency-free (stdlib only). Run on the host with plain ``python3``.

    # one user.created event with an auto-generated payload + idempotency key
    python3 examples/publisher.py

    # custom type + payload
    python3 examples/publisher.py --type user.updated --payload '{"id": 7, "email": "a@b.com"}'

    # fixed idempotency key (re-sending the same key is deduped by the service)
    python3 examples/publisher.py --key signup-7

    # a quick burst
    python3 examples/publisher.py --type user.created --count 5
"""
import argparse
import json
import os
import urllib.request
import urllib.error
import uuid


def post_event(service_url: str, event_type: str, payload: dict, key: str) -> tuple[int, dict]:
    body = json.dumps({"event_type": event_type, "payload": payload}).encode()
    req = urllib.request.Request(
        f"{service_url.rstrip('/')}/v1/events",
        data=body, method="POST",
        headers={"Content-Type": "application/json", "Idempotency-Key": key},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read() or "null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or "null")


def main():
    ap = argparse.ArgumentParser(description="Publish events to the webhook delivery service.")
    ap.add_argument("--service", default=os.environ.get("SERVICE_URL", "http://localhost:8000"),
                    help="Webhook service base URL (default: http://localhost:8000)")
    ap.add_argument("--type", default="user.created", help="Event type (default: user.created)")
    ap.add_argument("--payload", default=None,
                    help="JSON payload string (default: an auto-generated user object)")
    ap.add_argument("--key", default=None,
                    help="Idempotency-Key (default: a random uuid per event)")
    ap.add_argument("--count", type=int, default=1, help="How many events to send (default: 1)")
    args = ap.parse_args()

    if args.payload:
        try:
            base_payload = json.loads(args.payload)
        except json.JSONDecodeError as e:
            raise SystemExit(f"--payload is not valid JSON: {e}")
    else:
        base_payload = None

    for i in range(args.count):
        uid = str(uuid.uuid4())
        payload = base_payload if base_payload is not None else {
            "user_id": uid, "email": f"user-{i}@example.com", "n": i,
        }
        # A fixed --key with count==1 is used verbatim (lets you demo dedup by
        # re-running). Otherwise each event gets a distinct key.
        if args.key and args.count == 1:
            key = args.key
        elif args.key:
            key = f"{args.key}-{uid}"
        else:
            key = uid
        status, resp = post_event(args.service, args.type, payload, key)
        tag = "duplicate" if resp and resp.get("duplicate") else "accepted"
        print(f"[{i+1}/{args.count}] {args.type}  HTTP {status}  ({tag})  "
              f"event_id={resp.get('event_id') if resp else None}  key={key}")


if __name__ == "__main__":
    main()
