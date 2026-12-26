# HookRelay

HookRelay is a webhook ingestion and delivery service built with Python, FastAPI, PostgreSQL, RabbitMQ, and Redis. It accepts Razorpay-style HMAC-SHA256 signed webhooks, persists them using the transactional outbox pattern, delivers them asynchronously via RabbitMQ workers with exponential-backoff retries and a dead-letter queue, and provides a server-rendered dashboard, event inspector, and mock merchant simulator.

> **Note:** HookRelay is a learning/demo project and is **not production-ready**. Established webhook delivery services (such as Svix, Hookdeck, or AWS EventBridge) exist for production workloads.

## Architecture

```mermaid
flowchart LR
    Sender[Sender / k6] -->|POST /webhooks/1| API[API - FastAPI]
    API -->|Cache & Rate Limit| Redis[(Redis)]
    API -->|INSERT pending| PG[(PostgreSQL Primary)]
    PG -->|Streaming Replication| PGR[(PostgreSQL Replica)]
    API -->|Read Queries| PGR
    Publisher[Outbox Publisher] -->|FOR UPDATE SKIP LOCKED| PG
    Publisher -->|Publish events| RMQ[(RabbitMQ)]
    RMQ -->|Consume events| Worker[Worker]
    Worker -->|Cache lookup| Redis
    Worker -->|Update status / retries| PG
    Worker -->|POST webhook| Mock[Mock Merchant]
    Worker -->|Max attempts -> DLQ| RMQDead[(RabbitMQ events.dead)]
```

## Run with Docker Compose

1. Optional: copy `.env.example` to `.env` to customize settings (defaults are wired in `docker-compose.yml`).
2. Start all services:

   ```bash
   docker compose up --build
   ```

3. Open the UI and endpoints:
   - Dashboard: http://localhost:8000/dashboard
   - Simulator: http://localhost:8000/simulator
   - Mock merchant: http://localhost:9000
   - RabbitMQ Management: http://localhost:15672 (`guest` / `guest`)

## Run with kind (Kubernetes)

1. Create the `kind` cluster using `kind.yaml` (maps host ports `8000` and `9000` to NodePorts `30080` and `30090`):

   ```bash
   kind create cluster --name hookrelay --config kind.yaml
   ```

2. Build and load the local image:

   ```bash
   docker build -t hookrelay:local .
   kind load docker-image hookrelay:local --name hookrelay
   ```

3. Apply manifests and wait for rollouts:

   ```bash
   kubectl apply -f k8s/
   kubectl rollout status statefulset/postgres --timeout=180s
   kubectl rollout status statefulset/rabbitmq --timeout=180s
   kubectl rollout status deployment/redis --timeout=120s
   kubectl rollout status deployment/postgres-replica --timeout=180s
   kubectl rollout status deployment/mock --timeout=120s
   kubectl rollout status deployment/api --timeout=180s
   kubectl rollout status deployment/publisher --timeout=120s
   kubectl rollout status deployment/worker --timeout=120s
   ```

4. Open http://localhost:8000/dashboard and http://localhost:9000/received.

## Demo Steps

1. **Dashboard (`/dashboard`):**
   - Click **Send 1**, **Send duplicate**, **Send bad signature**, or **Send burst of 30** to observe ingestion, deduplication, `401` signature rejection, and `429` rate limiting.
   - Toggle mock behavior with **Mock up**, **Mock down** (`500` responses triggering retries and DLQ), and **Mock slow** (`10s` delay triggering `5s` worker timeout).
   - Use **Switch reads to primary/replica** to inspect read-replica behavior and **Clear finished events** to reset completed events and Redis stats.
2. **Event Detail & Replay (`/events/{id}`):**
   - Click **View** on any event in the dashboard table to inspect its payload, headers, attempt count, and last error.
   - Click **Replay** on `delivered` or `dead` events to re-queue them.
3. **Simulator (`/simulator`):**
   - Switch mock mode and send individual signed test events.
4. **CLI Sender (`send.py`):**
   - Send events from inside the `api` container:

     ```bash
     docker compose exec api python send.py --count 5
     docker compose exec api python send.py --id custom-evt-1
     docker compose exec api python send.py --bad-signature
     ```

## Test Results

| Test | Sent | HTTP 200 | Delivered | Lost | Duplicates | p95 (ms) |
| --- | --- | --- | --- | --- | --- | --- |
| Load test (`load.js`) | 600| 600| 600| 0| 0| 27.06|
| Worker-kill test | | | | | | |

## Limitations

- **Not production-ready:** Built as a single-tenant demo; established managed webhook services exist for production use.
- **Single seeded endpoint:** Only endpoint `1` is seeded at startup (`SEED_TARGET_URL`, `SEED_SECRET`), with no CRUD API for managing endpoints.
- **No authentication:** `/dashboard`, `/simulator`, `/api/events`, and `/events/{id}/replay` have no authentication or authorization.
- **Polling outbox:** `publisher.py` polls PostgreSQL every `0.5s` in batches of `50` rather than using WAL/CDC streaming.
- **Single-instance stateful components:** PostgreSQL primary, RabbitMQ, and Redis run as single instances without automated HA failover.
- **In-memory mock state:** `mock.py` tracks mode and received counts in process memory.
- **Fixed-window rate limiting:** Redis fixed-window counters allow up to 2x burst across window boundaries.
