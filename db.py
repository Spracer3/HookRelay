import os
import psycopg
import redis
import redis.asyncio

DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://hookrelay:hookrelay@postgres:5432/hookrelay",
)
REDIS_URL = os.environ.get("REDIS_URL", "redis://redis:6379/0")
REDIS_TIMEOUT = 0.5
ENDPOINT_CACHE_TTL = 60
SEED_TARGET_URL = os.environ.get("SEED_TARGET_URL", "http://mock:9000/hook")
SEED_SECRET = os.environ.get("SEED_SECRET", "whsec_test")

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS endpoints (
    id SERIAL PRIMARY KEY,
    target_url TEXT NOT NULL,
    secret TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    id BIGSERIAL PRIMARY KEY,
    endpoint_id INTEGER NOT NULL REFERENCES endpoints(id),
    provider_event_id TEXT NOT NULL,
    raw_body BYTEA NOT NULL,
    headers JSONB NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'queued', 'delivered', 'dead')),
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (endpoint_id, provider_event_id)
);

CREATE INDEX IF NOT EXISTS idx_events_pending_due
    ON events (next_attempt_at, id)
    WHERE status = 'pending';
"""


def get_sync_redis() -> redis.Redis:
    return redis.Redis.from_url(
        REDIS_URL,
        socket_connect_timeout=REDIS_TIMEOUT,
        socket_timeout=REDIS_TIMEOUT,
        decode_responses=True,
    )


def get_async_redis() -> redis.asyncio.Redis:
    return redis.asyncio.Redis.from_url(
        REDIS_URL,
        socket_connect_timeout=REDIS_TIMEOUT,
        socket_timeout=REDIS_TIMEOUT,
        decode_responses=True,
    )


def init_db() -> None:
    """Create schema if missing and seed endpoint id 1."""
    with psycopg.connect(DATABASE_URL) as conn:
        with conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(424242)")
            conn.execute(SCHEMA_SQL)
            conn.execute(
                """
                INSERT INTO endpoints (id, target_url, secret)
                VALUES (1, %s, %s)
                ON CONFLICT (id) DO UPDATE SET target_url = EXCLUDED.target_url
                """,
                (SEED_TARGET_URL, SEED_SECRET),
            )
            conn.execute(
                """
                SELECT setval(
                    pg_get_serial_sequence('endpoints', 'id'),
                    COALESCE((SELECT MAX(id) FROM endpoints), 1)
                )
                """
            )
    try:
        r = get_sync_redis()
        r.delete("endpoint:1")
        r.close()
    except Exception:
        pass
