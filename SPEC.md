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

## Part 1 (Done)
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

## Part 2 (Implemented)
1. `worker` process:
   - Consumes durable queue `"events"`, prefetch `1`, manual ack.
   - Per message, in one DB transaction: `SELECT ... FOR UPDATE`, skip+ack if missing or `status != 'queued'`, POST `raw_body` unchanged to `target_url` forwarding `Content-Type`, `X-Razorpay-Signature`, and `x-razorpay-event-id` with `5s` timeout, increment `attempts`.
   - `2xx`: `status = 'delivered'`, clear `last_error`.
   - Failure (`non-2xx`, timeout, connection error): save `last_error`; if `attempts < 5`, set `status = 'pending'` and `next_attempt_at = now + 2 * 2^(attempts - 1)` seconds (`2, 4, 8, 16`); if `attempts = 5`, publish event id (persistent, publisher confirm) to durable queue `"events.dead"` and set `status = 'dead'`.
   - Commit, then ack. Reconnects on RabbitMQ or Postgres restart.
2. `publisher` selects `pending` rows with `next_attempt_at` due or `NULL`.
3. `mock` process (FastAPI, port `9000` published to host):
   - `POST /hook`: record event id, then `up` -> `200`, `down` -> `500`, `slow` -> `await asyncio.sleep(10)` then `200`.
   - `POST /mode/{up|down|slow}`, default `up`.
   - `GET /received`: event id -> times received.
4. Startup sets endpoint `1` `target_url` to `http://mock:9000/hook` even if row already exists.
5. `worker` and `mock` added to `docker-compose.yml`.

## Part 3 (Implemented)
1. `GET /dashboard`: server-rendered HTML with status counts, latest 50 events (`id`, `provider_event_id`, event type, `status`, `attempts`, `created_at`, link to detail), and 3s auto-refresh.
2. `GET /events/{id}`: payload, headers, `status`, `attempts`, `last_error`, `next_attempt_at` (404 if missing), and Replay button only when `dead` or `delivered`.
3. `POST /events/{id}/replay`: atomically resets `dead`/`delivered` event to `pending` (`attempts = 0`, `next_attempt_at = NOW()`, `last_error = NULL`) and 303s to `/events/{id}` (409 otherwise, 404 if missing).
4. `GET /api/events?status=&limit=` (default 50, max 100) and `GET /api/events/{id}` JSON endpoints.
5. `GET /simulator` (plus `POST /simulator/mode/{up|down|slow}` and `POST /simulator/send`): shows mock mode via `GET /mode` on `mock` (or unreachable state), mode buttons, and signed test event sender reusing `send.py`.
6. Nav links across pages and `MOCK_URL` added to `docker-compose.yml`.

## Part 4 (Implemented)
1. `POST /simulator/send` POSTs the signed event over HTTP to `api`'s own `/webhooks/1` without blocking the event loop and displays the HTTP status code on `/simulator`.
2. `redis` added to `docker-compose.yml` with healthcheck; `api` and `worker` do not depend on `redis` to start.
3. Endpoint config (`target_url`, `secret`) cached in Redis at `endpoint:{id}` (TTL 60s), used by `api` and `worker`, and deleted on startup endpoint upsert.
4. Fixed-window atomic Redis rate limiting on `POST /webhooks/{id}` per endpoint, counted only after valid signature, using `RATE_LIMIT` (default 20) and `RATE_WINDOW` (default 10s); returns `429` with `Retry-After` when exceeded.
5. Both endpoint cache and rate limiter fail open with short Redis timeouts when Redis is down.
6. `.github/workflows/ci.yml` byte-compiles Python files and runs `docker compose build` on push and pull request.
