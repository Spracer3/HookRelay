# HookRelay Specification

## Rules
- Work in 6 parts; implement only the active part requested.
- Keep code minimal, no extra features, no long explanations.
- Do NOT write or run tests, start containers, or commit. User tests manually.

## Context
- Stack: Python, FastAPI, PostgreSQL, RabbitMQ, Redis (later), Docker Compose.
- One codebase, separate processes: `api`, `publisher`, `worker`, `mock`.
- Flow: `sender -> api -> Postgres -> publisher -> RabbitMQ -> worker -> mock`.
- Later parts: retries + dead-letter queue, UI (`/dashboard`, `/events/{id}`, `/simulator`), Redis cache + rate limit, CI, Kubernetes, read replica, load and failure tests.

## Part 1
1. Tables:
   - `endpoints(id, target_url, secret)`
   - `events(id, endpoint_id, provider_event_id, raw_body bytes, headers, status pending|queued|delivered|dead, attempts, next_attempt_at, last_error, created_at, updated_at)`
   - Unique `(endpoint_id, provider_event_id)`. Seed endpoint id `1`.
2. `POST /webhooks/{endpoint_id}`:
   - Verify `X-Razorpay-Signature` (HMAC-SHA256 of raw body, constant-time compare).
   - Deduplicate on `x-razorpay-event-id`.
   - Insert as `pending`, return `200` only after commit.
   - Duplicate: `200`, no new row.
   - Bad signature: `401`.
   - `api` must work while RabbitMQ is down.
3. Outbox `publisher`:
   - Selects due `pending` rows with `FOR UPDATE SKIP LOCKED`.
   - Publishes persistent messages to durable queue `"events"` with publisher confirms.
   - Marks them `queued`.
   - Reconnects if RabbitMQ restarts.
4. `send.py`:
   - Run inside the `api` container.
   - Default URL `http://localhost:8000`.
   - Options: `--count`, `--id`, `--bad-signature`.
   - Prints each response code.
5. `docker-compose.yml`:
   - Services: `api` (port `8000`), `publisher`, `postgres` (user and db `"hookrelay"`), `rabbitmq` (management image, port `15672`, fixed hostname, volume).
   - Healthchecks, `.env.example`, `.gitignore`.
