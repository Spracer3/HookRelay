# HookRelay Design Document

> **Disclaimer:** HookRelay is a learning and demonstration project. It is **not production-ready**. For production webhook delivery, established services (such as Svix, Hookdeck, or AWS EventBridge) should be used.

## 1. High-Level Design (HLD)

HookRelay separates webhook **ingestion** from **delivery** using a PostgreSQL-backed transactional outbox and RabbitMQ work queue:

- **`api` (FastAPI / Uvicorn):** Receives `POST /webhooks/{endpoint_id}`, verifies HMAC-SHA256 signatures, enforces per-endpoint Redis rate limits, and writes events to PostgreSQL. Also serves the HTML dashboard (`/dashboard`), event inspector (`/events/{id}`), simulator (`/simulator`), and JSON API (`/api/events`). Runs 2 replicas behind a `NodePort` Service in Kubernetes.
- **`publisher` (Python):** Polls PostgreSQL for due `pending` events (`FOR UPDATE SKIP LOCKED`), publishes persistent messages to RabbitMQ queue `events` with publisher confirms, and marks them `queued`. Runs 1 replica.
- **`worker` (Python):** Consumes from RabbitMQ `events` (`prefetch_count=1`, manual ack), delivers the raw payload via HTTP POST to the endpoint's `target_url`, and updates status (`delivered`, `pending` for retry, or `dead` + `events.dead` DLQ). Runs 3 replicas in Kubernetes.
- **`mock` (FastAPI / Uvicorn):** Simulates a merchant receiver (`up`, `down`, `slow`) and records per-event delivery counts in memory.
- **Data Stores:**
  - **PostgreSQL 16:** Primary StatefulSet (`postgres`) for all writes; streaming replica Deployment (`postgres-replica`) for optional read offloading.
  - **RabbitMQ 3:** StatefulSet with durable queues `events` and `events.dead`.
  - **Redis 7:** Deployment used for endpoint config caching, fixed-window rate limiting, shared stats, activity log, and read-DB toggle.

## 2. Low-Level Design (LLD)

### Database Tables

Defined in `db.py`:

- **`endpoints`**
  - `id SERIAL PRIMARY KEY`
  - `target_url TEXT NOT NULL`
  - `secret TEXT NOT NULL`
  - Seeded at startup with `id = 1` (`SEED_TARGET_URL`, `SEED_SECRET`) under `pg_advisory_xact_lock(424242)`.

- **`events`**
  - `id BIGSERIAL PRIMARY KEY`
  - `endpoint_id INTEGER NOT NULL REFERENCES endpoints(id)`
  - `provider_event_id TEXT NOT NULL`
  - `raw_body BYTEA NOT NULL`
  - `headers JSONB NOT NULL`
  - `status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'queued', 'delivered', 'dead'))`
  - `attempts INTEGER NOT NULL DEFAULT 0`
  - `next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
  - `last_error TEXT`
  - `created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
  - `updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()`
  - `UNIQUE (endpoint_id, provider_event_id)`
  - Partial index: `idx_events_pending_due ON events (next_attempt_at, id) WHERE status = 'pending'`

### Event State Machine

```mermaid
stateDiagram-v2
    [*] --> pending: POST /webhooks/{id} (committed)
    pending --> queued: Publisher sends to RabbitMQ events
    queued --> delivered: Worker gets HTTP 2xx
    queued --> pending: Worker failure & attempts < 5 (backoff)
    queued --> dead: Worker failure & attempts == 5 (published to events.dead)
    delivered --> pending: POST /events/{id}/replay
    dead --> pending: POST /events/{id}/replay
```

### API Endpoints

- `GET /health`: Returns `{"status": "ok"}` (used by Kubernetes readiness/liveness probes).
- `POST /webhooks/{endpoint_id}`:
  - Verifies `X-Razorpay-Signature` using `hmac.compare_digest` over raw request bytes (`401` if invalid, `404` if endpoint missing).
  - Enforces Redis rate limit (`429` with `Retry-After` if exceeded).
  - Requires `x-razorpay-event-id` (`400` if missing).
  - Inserts into `events` with `ON CONFLICT (endpoint_id, provider_event_id) DO NOTHING`; returns `200` for both new and duplicate events.
- `GET /dashboard`, `POST /dashboard/demo/{one|duplicate|bad_sig|burst30}`, `POST /dashboard/clear`, `POST /dashboard/read-db/{primary|replica}`: Server-rendered dashboard and controls.
- `GET /events/{event_id}`, `POST /events/{event_id}/replay`: Event detail page and atomic replay (`303` redirect when `dead` or `delivered`, `409` otherwise, `404` if missing).
- `GET /api/events?status=&limit=` (default `50`, max `100`), `GET /api/events/{event_id}`: JSON read APIs.
- `GET /simulator`, `POST /simulator/mode/{up|down|slow}`, `POST /simulator/send`: Mock control and signed event sender.
- Middleware adds `X-Served-By: <hostname>` to all HTTP responses.

## 3. Sequence Diagram

```mermaid
sequenceDiagram
    participant S as Sender
    participant A as API
    participant R as Redis
    participant P as Postgres Primary
    participant Pub as Publisher
    participant Q as RabbitMQ
    participant W as Worker
    participant M as Mock Merchant

    S->>A: POST /webhooks/1 (body, X-Razorpay-Signature, x-razorpay-event-id)
    A->>R: GET endpoint:1
    alt Cache miss / Redis down
        A->>P: SELECT target_url, secret FROM endpoints WHERE id=1
        A->>R: SET endpoint:1 (TTL 60s)
    end
    A->>A: Verify HMAC-SHA256 signature
    A->>R: Lua INCR/EXPIRE ratelimit:1:<window>
    A->>P: INSERT INTO events ... ON CONFLICT DO NOTHING
    A-->>S: 200 OK

    loop Every 0.5s
        Pub->>P: SELECT id FROM events WHERE status='pending' AND next_attempt_at <= NOW() FOR UPDATE SKIP LOCKED LIMIT 50
        Pub->>Q: basic_publish(events, {"event_id": id}, persistent) + confirm
        Pub->>P: UPDATE events SET status='queued'
    end

    Q->>W: Deliver message (prefetch=1)
    W->>P: SELECT ... FROM events WHERE id=%s FOR UPDATE
    W->>M: POST target_url (raw_body, forwarded headers, 5s timeout)
    alt HTTP 2xx
        W->>P: UPDATE events SET status='delivered', attempts=attempts+1, last_error=NULL
    else Failure & attempts < 5
        W->>P: UPDATE events SET status='pending', next_attempt_at=NOW()+2*2^(attempts-1)s
    else Failure & attempts == 5
        W->>Q: basic_publish(events.dead, {"event_id": id}, persistent) + confirm
        W->>P: UPDATE events SET status='dead'
    end
    W->>P: COMMIT
    W->>Q: basic_ack
```

## 4. Core Mechanisms

### Transactional Outbox
`api.py` writes incoming webhooks only to PostgreSQL (`status = 'pending'`) and never connects to RabbitMQ. Ingestion therefore remains available even when RabbitMQ is down. `publisher.py` polls every `0.5s` (`POLL_INTERVAL = 0.5`) for up to `50` (`BATCH_SIZE = 50`) due rows using `FOR UPDATE SKIP LOCKED`, publishes persistent messages with publisher confirms enabled, and updates `status = 'queued'` before committing the transaction.

### Idempotency
- **Ingestion:** `UNIQUE (endpoint_id, provider_event_id)` paired with `INSERT ... ON CONFLICT DO NOTHING RETURNING id` prevents duplicate rows for the same provider event ID; duplicates return `200`.
- **Worker guard:** Each worker locks the event row with `SELECT ... FOR UPDATE` and skips/acks if the row is missing or `status != 'queued'`.

### At-Least-Once Delivery
Workers consume with `prefetch_count=1` and `auto_ack=False`, committing the PostgreSQL transaction before calling `basic_ack`. If a worker crashes after sending the HTTP POST to the merchant but before committing and acking, RabbitMQ requeues the unacked message and another worker delivers it again. Delivery is therefore at-least-once, and duplicate deliveries at the merchant are possible under worker failure.

### Retries & Dead-Letter Queue (DLQ)
- Worker HTTP requests use a `5s` timeout (`HTTP_TIMEOUT = 5`).
- Up to `MAX_ATTEMPTS = 5` attempts are made. On failure (non-2xx, timeout, or connection error) when `new_attempts < 5`, `status` returns to `pending` with `next_attempt_at = NOW() + 2 * 2^(new_attempts - 1)` seconds (`2s`, `4s`, `8s`, `16s`).
- On the 5th failed attempt, the worker publishes `{"event_id": event_id}` (persistent, with publisher confirms) to the durable `events.dead` queue and sets `status = 'dead'`.
- Operators can replay `dead` or `delivered` events via `POST /events/{id}/replay`.

### Caching
Both `api.py` and `worker.py` cache `{"target_url", "secret"}` in Redis under `endpoint:{id}` with `ENDPOINT_CACHE_TTL = 60` seconds. Startup (`db.init_db()`) deletes `endpoint:1` to invalidate stale config. Redis operations use `REDIS_TIMEOUT = 0.5`s and fail open to PostgreSQL on error.

### Rate Limiting
`api.py` enforces a fixed-window counter per endpoint in Redis using an atomic Lua script (`INCR` + `EXPIRE` on first increment) keyed by `ratelimit:{endpoint_id}:{window_id}` where `window_id = int(time.time()) // RATE_WINDOW`. Defaults are `RATE_LIMIT = 20` and `RATE_WINDOW = 10`s. Rate limiting runs **after** signature verification so unauthenticated requests do not consume quota. Exceeding the limit returns `429` with `Retry-After`. If Redis is unavailable, rate limiting fails open.

### Load Balancing
In Kubernetes (`k8s/app.yaml`), `api` runs `2` replicas behind the `api` Service (`NodePort 30080`), and `worker` runs `3` replicas competing on RabbitMQ's `events` queue (`prefetch_count=1`). `api` sets `X-Served-By: <hostname>` on responses to expose which pod served each request.

### Replication Lag
In Kubernetes (`k8s/postgres.yaml`), `postgres-replica` initializes via `pg_basebackup -R` and streams WAL from `postgres`. Read routes (`/dashboard`, `/events/{id}`, `/api/events*`) query `DATABASE_READ_URL` when `read_db_mode` is `"replica"` (default) and `DATABASE_READ_URL != DATABASE_URL`. Single-row lookups (`fetch_one=True`) fall back to `DATABASE_URL` on error or when the row is not yet visible (`None`), mitigating replication lag for newly ingested events. List queries fall back on connection/query error.

## 5. Failure Cases

- **RabbitMQ down:** `api` continues accepting and persisting webhooks as `pending`; `publisher` and `worker` log the error and reconnect every `2.0s` (`RECONNECT_DELAY`).
- **Redis down:** Endpoint caching, rate limiting, stats, and activity logging fail open (`0.5s` timeout); the dashboard displays a fail-open banner.
- **PostgreSQL down:** `api` retries `init_db()` every `2s` during startup; `publisher` and `worker` reconnect every `2.0s`.
- **Worker killed mid-flight:** Unacked messages are requeued by RabbitMQ and processed by remaining or restarted worker pods.
- **Merchant down or slow:** `5s` timeout triggers backoff retries and eventual DLQ placement after `5` attempts.

## 6. Tradeoffs

- **Polling outbox vs. CDC (e.g., Debezium):** Polling every `0.5s` avoids additional infrastructure at the cost of up to `0.5s` queuing latency and steady background queries.
- **Fixed-window rate limiting vs. sliding window/token bucket:** A single Lua `INCR`/`EXPIRE` is simple and atomic, but permits up to 2x bursts across window boundaries.
- **Synchronous `urllib.request` in `worker.py` vs. async I/O:** Simple with `prefetch_count=1` and bounded memory, scaling horizontally via worker replicas rather than per-process concurrency.
- **Per-request PostgreSQL connections in `api.py` vs. connection pool:** Keeps `api.py` stateless and simple, but adds TCP/TLS/auth handshake overhead under higher request rates.

## 7. Future Scaling

- **Database & Queue Sharding:** Shard `events` by `endpoint_id` (consistent hashing) with one `publisher` per shard, and partition queues or move to partitioned streams (e.g., Kafka or SQS FIFO grouped by `endpoint_id`) so noisy tenants do not head-of-line block others.
- **AWS Architecture Mapping:**
  - `api`, `publisher`, `worker` -> Amazon ECS or EKS behind an Application Load Balancer (ALB).
  - `postgres` + `postgres-replica` -> Amazon RDS for PostgreSQL (Multi-AZ primary + Read Replicas) or Aurora.
  - `rabbitmq` -> Amazon MQ (RabbitMQ) or Amazon SQS (with native DLQ).
  - `redis` -> Amazon ElastiCache for Redis.
  - Endpoint secrets -> AWS Secrets Manager / KMS.
