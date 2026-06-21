"""FastAPI ingestion API: events, endpoints, subscriptions, retry policy, manual retry.

Also serves a read-only Web UI (see ``api/static/index.html``) for browsing
events, inspecting delivery attempts, listing subscriptions, and triggering
manual retries.
"""
import pathlib
from contextlib import asynccontextmanager

from fastapi import FastAPI, Header, HTTPException, Query, Response
from fastapi.responses import RedirectResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from psycopg.types.json import Jsonb

from db.pool import pool
from db import queries as q
from core.matching import validate_pattern, validate_event_type
from core.config import settings
from core.backoff import resolve_policy

STATIC_DIR = pathlib.Path(__file__).parent / "static"


@asynccontextmanager
async def lifespan(app):
    await pool.open()
    yield
    await pool.close()


app = FastAPI(title="Webhook Delivery Service", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"status": "ok"}


# --------------------------------------------------------------------------- events

class EventIn(BaseModel):
    event_type: str
    payload: dict


@app.post("/v1/events", status_code=202)
async def ingest(evt: EventIn, idempotency_key: str = Header(...)):
    try:
        validate_event_type(evt.event_type)
    except ValueError as e:
        raise HTTPException(422, str(e))

    async with pool.connection() as conn:
        cur = await conn.execute(q.INSERT_EVENT, {
            "key": idempotency_key,
            "type": evt.event_type,
            "payload": Jsonb(evt.payload),
        })
        row = await cur.fetchone()
        if row is None:
            # Duplicate idempotency key — accepted and idempotent; return the existing id.
            cur = await conn.execute(q.SELECT_EVENT_BY_KEY, {"key": idempotency_key})
            existing = await cur.fetchone()
            return {
                "accepted": True,
                "event_id": str(existing["event_id"]) if existing else None,
                "duplicate": True,
            }
    return {"accepted": True, "event_id": str(row["event_id"]), "duplicate": False}


# ------------------------------------------------------------------------ endpoints

class EndpointIn(BaseModel):
    tenant_id: str
    url: str
    secret: str                  # shared key: subscriber supplies it; we sign payloads with it
    patterns: list[str] = []


@app.post("/v1/endpoints", status_code=201)
async def register_endpoint(body: EndpointIn, response: Response):
    for p in body.patterns:
        try:
            validate_pattern(p)
        except ValueError as e:
            raise HTTPException(422, str(e))
    # Normalize so pattern order / duplicates don't defeat the dedup check.
    patterns = sorted(set(body.patterns))
    async with pool.connection() as conn:
        params = {"tenant_id": body.tenant_id, "url": body.url, "patterns": patterns}
        # Fast path: already registered? (the common, non-racing case)
        cur = await conn.execute(q.FIND_ENDPOINT, params)
        existing = await cur.fetchone()
        if existing:
            response.status_code = 200      # 200 (not 201) signals "already existed"
            return {"endpoint_id": str(existing["endpoint_id"]), "duplicate": True}
        # Insert. The unique index + ON CONFLICT makes this safe even if two
        # identical registrations race past the check above.
        cur = await conn.execute(q.REGISTER_ENDPOINT, {**params, "secret": body.secret})
        row = await cur.fetchone()
        if row is None:
            # Lost the race: another request inserted the same endpoint. Reuse it.
            cur = await conn.execute(q.FIND_ENDPOINT, params)
            existing = await cur.fetchone()
            response.status_code = 200
            return {"endpoint_id": str(existing["endpoint_id"]), "duplicate": True}
    return {"endpoint_id": str(row["endpoint_id"]), "duplicate": False}


class SubscribeIn(BaseModel):
    patterns: list[str]


@app.post("/v1/endpoints/{endpoint_id}/subscriptions", status_code=200)
async def subscribe(endpoint_id: str, body: SubscribeIn):
    for p in body.patterns:
        try:
            validate_pattern(p)
        except ValueError as e:
            raise HTTPException(422, str(e))
    async with pool.connection() as conn:
        cur = await conn.execute(q.ADD_SUBSCRIPTIONS, {"p": body.patterns, "id": endpoint_id})
        if not await cur.fetchone():
            raise HTTPException(404, "endpoint not found")
    return {"endpoint_id": endpoint_id, "patterns": body.patterns}


class RetryPolicyIn(BaseModel):
    strategy: str | None = None        # exponential | linear | fixed
    base_s: float | None = None
    factor: float | None = None
    cap_s: float | None = None
    jitter_s: float | None = None
    max_attempts: int | None = None


@app.put("/v1/endpoints/{endpoint_id}/retry-policy", status_code=200)
async def set_retry_policy(endpoint_id: str, body: RetryPolicyIn):
    override = {k: v for k, v in body.model_dump().items() if v is not None}
    try:
        resolve_policy(override, settings.default_policy)   # validates the merged result
    except (ValueError, KeyError) as e:
        raise HTTPException(422, f"invalid retry policy: {e}")
    async with pool.connection() as conn:
        cur = await conn.execute(q.SET_RETRY_POLICY, {
            "p": Jsonb(override) if override else None, "id": endpoint_id,
        })
        if not await cur.fetchone():
            raise HTTPException(404, "endpoint not found")
    return {"endpoint_id": endpoint_id, "retry_policy": override or "default"}


# ----------------------------------------------------------------------- deliveries

@app.post("/v1/deliveries/{delivery_id}/retry", status_code=202)
async def manual_retry(delivery_id: str):
    async with pool.connection() as conn:
        cur = await conn.execute(q.MANUAL_RETRY, {"id": delivery_id})
        if not await cur.fetchone():
            raise HTTPException(409, "delivery not in a retryable state")
    return {"requeued": delivery_id}


@app.get("/v1/deliveries/{delivery_id}", status_code=200)
async def get_delivery(delivery_id: str):
    async with pool.connection() as conn:
        cur = await conn.execute(q.GET_DELIVERY, {"id": delivery_id})
        row = await cur.fetchone()
    if not row:
        raise HTTPException(404, "delivery not found")
    return {
        "delivery_id": str(row["delivery_id"]),
        "event_id": str(row["event_id"]),
        "endpoint_id": str(row["endpoint_id"]),
        "status": row["status"],
        "attempt_count": row["attempt_count"],
        "next_attempt_at": row["next_attempt_at"].isoformat(),
        "updated_at": row["updated_at"].isoformat(),
    }


@app.get("/v1/deliveries/{delivery_id}/attempts", status_code=200)
async def list_attempts(delivery_id: str):
    """Drill-down: the append-only attempt history for one delivery."""
    async with pool.connection() as conn:
        cur = await conn.execute(q.LIST_ATTEMPTS, {"id": delivery_id})
        rows = await cur.fetchall()
    return {"delivery_id": delivery_id, "attempts": rows}


# ------------------------------------------------------- read views (Web UI feeds)

@app.get("/v1/endpoints", status_code=200)
async def list_endpoints():
    """List subscriptions (endpoints) with their patterns and a delivery count."""
    async with pool.connection() as conn:
        cur = await conn.execute(q.LIST_ENDPOINTS)
        rows = await cur.fetchall()
    return {"endpoints": rows}


@app.get("/v1/events", status_code=200)
async def list_events(
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
):
    """Browse recent events, newest first, with per-event delivery status counts."""
    async with pool.connection() as conn:
        cur = await conn.execute(q.LIST_EVENTS, {"limit": limit, "offset": offset})
        rows = await cur.fetchall()
    return {"events": rows, "limit": limit, "offset": offset}


@app.get("/v1/events/{event_id}", status_code=200)
async def get_event(event_id: str):
    """An event plus the deliveries it fanned out to (drill-in target)."""
    async with pool.connection() as conn:
        cur = await conn.execute(q.GET_EVENT, {"id": event_id})
        event = await cur.fetchone()
        if not event:
            raise HTTPException(404, "event not found")
        cur = await conn.execute(q.LIST_DELIVERIES_FOR_EVENT, {"event_id": event_id})
        deliveries = await cur.fetchall()
    return {"event": event, "deliveries": deliveries}


# ------------------------------------------------------------------------- Web UI

if STATIC_DIR.is_dir():
    app.mount("/ui", StaticFiles(directory=str(STATIC_DIR), html=True), name="ui")

    @app.get("/", include_in_schema=False)
    async def root():
        return RedirectResponse(url="/ui/")
