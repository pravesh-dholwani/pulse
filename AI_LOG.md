# Webhook Delivery System — Design Log

A record of how I drove this design: the problems I framed, the challenges I raised against proposed approaches, the trade-offs I weighed, and the decisions I locked in as final. The emphasis here is the reasoning behind each call. (Session: 2026-06-21)

---

## 1. Framing the problem

I set the framing from the start: this is an **at-least-once, asynchronous fan-out system over HTTP to endpoints I don't control**, so the design has to assume delivery fails often and must never lose an event. I made **decoupling ingestion from delivery** the non-negotiable foundation everything else hangs off — if delivery is slow or failing, it must never block accepting events.

## 2. Challenging the queue count

I first mapped out several queues — ingestion, jobs, dead-letter, and one for logging delivery status — then challenged my own sketch: does each actually need to be a queue? I decided it doesn't. Status logging is a DB write the worker already performs, the dead-letter path is just a status flag, and a single delivery queue (reused for retries) is enough. **I cut the rest** because every queue is a moving part and an extra failure point for no benefit.

## 3. Stress-testing the write load

I challenged whether Postgres could survive the write volume — one event fans out to many deliveries and attempts, which is a lot of writes. That challenge is what forced the split I settled on: keep `events` + `deliveries` on the durable hot path, push the high-volume `delivery_attempts` to a batched, time-partitioned cold path, and let the queue absorb spikes so the DB degrades rather than falls over. I also held the line against over-building before metrics justify it.

## 4. Pressure-testing the front door

I raised the backpressure problem: what happens when producers outrun ingestion? I drove this to a firm rule — accept cheaply (`202`) with a durable log buffering bursts, and for *sustained* overload reject with `429` + a producer-side outbox so nothing is lost. The **bursts-vs-sustained** distinction is the principle I anchored the whole front end on.

## 5. Reworking the data model

I sketched three tables, then challenged it and revised it to **four** — fan-out needs an `endpoints`/subscriptions table to match against, and "current status" is the `deliveries` row itself, not a separate table. The call I was most deliberate about: **separating append-only attempt history from current delivery state**, so high-churn logging never sits on the same hot path as state.

## 6. Deciding where retries live

I pushed on whether retries should be driven from the queue or the database, and decided **Postgres owns the timing** (`next_attempt_at`) while the queue carries only what's due *now*. I explicitly refused to let both own the schedule — that's the bug that causes duplicate or divergent retries.

## 7. Settling the delivery guarantee

I questioned whether to prevent processing an event twice or accept it, and settled on **at-least-once**: lock so two workers can't send the same delivery simultaneously, but tolerate eventual duplicates and push dedup to the subscriber (via the event id). My governing rule from here on: **skips are forbidden, duplicates are tolerated.**

## 8. Features I required

- **Wildcard subscriptions** (`orders.*`, `orders.created.#`, `user.created.*`): I required pattern matching and insisted on a solution with **no schema restructure** — settling on trailing-wildcard semantics with an indexed candidate-set match.
- **Configurable retry policy:** I required backoff and max-attempts to be configurable per subscriber, settling on a system default with per-endpoint overrides (strategy, base, factor, cap, jitter, max-attempts).

## 9. Cutting security scope deliberately

When the design moved toward generated secrets with rotation, an endpoint verification handshake, and SSRF protection, **I rejected that scope for v1** and decided on a **shared key only, for simplicity**. I deferred the rest on the basis that it slots in later without changing the core flow — a conscious simplicity call, not an oversight.

## 10. Requiring a real queue — open-source only

I flagged that the design was leaning on Postgres as the queue with no dedicated dispatch broker, and decided **dispatch needs a real queue**. When offered Redis Streams or SQS, **I rejected SQS** because I wanted open-source only, and chose **Redis Streams** — while keeping Postgres as the source of truth and the broker carrying only work that's due now.

## 11. Correcting the recovery model

I proposed recovering by resending every delivery whose status isn't `succeeded`, then challenged that myself: it would resurrect abandoned (`exhausted`) deliveries on every restart and double-fire `inflight` ones a live worker is handling. The model I locked in instead: recover `pending`/`failed` that are **due**, plus reap stale `inflight` — and leave `exhausted` and `succeeded` alone.

---

## What I optimized for throughout

- **Simplicity first** — don't over-build; lean on Postgres until metrics justify more.
- **Open-source components** — Redis Streams over SQS.
- **Never lose an event; tolerate duplicates** — the asymmetry that drove the retry, recovery, and dedup decisions.
- **One source of truth** — Postgres owns state and retry timing; the broker stays disposable.