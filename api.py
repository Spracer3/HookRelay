from contextlib import asynccontextmanager
import hashlib
import hmac
import json

from fastapi import FastAPI, HTTPException, Request
import psycopg

from db import DATABASE_URL, init_db


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    yield


app = FastAPI(title="HookRelay", lifespan=lifespan)


@app.post("/webhooks/{endpoint_id}")
async def receive_webhook(endpoint_id: int, request: Request):
    raw_body = await request.body()
    signature = request.headers.get("x-razorpay-signature", "")
    provider_event_id = request.headers.get("x-razorpay-event-id", "")

    async with await psycopg.AsyncConnection.connect(DATABASE_URL) as conn:
        row = await (
            await conn.execute(
                "SELECT secret FROM endpoints WHERE id = %s",
                (endpoint_id,),
            )
        ).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="Endpoint not found")

        secret = row[0]
        expected = hmac.new(
            secret.encode("utf-8"),
            raw_body,
            hashlib.sha256,
        ).hexdigest()
        if not signature or not hmac.compare_digest(expected, signature):
            raise HTTPException(status_code=401, detail="Invalid signature")

        if not provider_event_id:
            raise HTTPException(status_code=400, detail="Missing x-razorpay-event-id")

        headers_json = json.dumps(dict(request.headers))
        async with conn.transaction():
            await conn.execute(
                """
                INSERT INTO events (
                    endpoint_id, provider_event_id, raw_body, headers, status, next_attempt_at
                )
                VALUES (%s, %s, %s, %s::jsonb, 'pending', NOW())
                ON CONFLICT (endpoint_id, provider_event_id) DO NOTHING
                """,
                (endpoint_id, provider_event_id, raw_body, headers_json),
            )

    return {"status": "ok"}
