import asyncio
from contextlib import asynccontextmanager
import hashlib
import hmac
import html
import json
import os
import time
from typing import Literal
import urllib.error
import urllib.parse
import urllib.request

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, RedirectResponse
import psycopg

from db import DATABASE_URL, ENDPOINT_CACHE_TTL, get_async_redis, init_db
from send import build_signed_event

MOCK_URL = os.environ.get("MOCK_URL", "http://mock:9000").rstrip("/")
API_SELF_URL = os.environ.get("API_SELF_URL", "http://127.0.0.1:8000").rstrip("/")
RATE_LIMIT = int(os.environ.get("RATE_LIMIT", "20"))
RATE_WINDOW = int(os.environ.get("RATE_WINDOW", "10"))

RATE_LIMIT_LUA = """
local current = redis.call("INCR", KEYS[1])
if current == 1 then
    redis.call("EXPIRE", KEYS[1], ARGV[1])
end
local ttl = redis.call("TTL", KEYS[1])
return {current, ttl}
"""

redis_client = None

CSS = (
    "body{font-family:system-ui,sans-serif;max-width:960px;margin:24px auto;padding:0 16px;color:#111}"
    "nav{margin-bottom:16px;padding-bottom:8px;border-bottom:1px solid #ddd}"
    "nav a{margin-right:12px;text-decoration:none;color:#0366d6}"
    "table{width:100%;border-collapse:collapse;font-size:14px}"
    "th,td{text-align:left;padding:6px 8px;border-bottom:1px solid #eee}"
    "pre{background:#f6f8fa;padding:10px;overflow-x:auto;font-size:13px}"
    "button{padding:6px 12px;cursor:pointer;margin-right:6px}"
    ".stats span{margin-right:16px;font-weight:600}"
    ".err{color:#b00020}.msg{color:#0a662a}"
)


def render_page(title: str, body: str, refresh: int | None = None) -> HTMLResponse:
    meta = f'<meta http-equiv="refresh" content="{refresh}">' if refresh else ""
    doc = (
        f"<!doctype html><html><head><meta charset='utf-8'>{meta}"
        f"<title>{html.escape(title)}</title><style>{CSS}</style></head>"
        f"<body><nav><a href='/dashboard'>Dashboard</a>"
        f"<a href='/simulator'>Simulator</a></nav>{body}</body></html>"
    )
    return HTMLResponse(doc)


def decode_payload(raw_body: bytes | memoryview) -> str:
    return bytes(raw_body).decode("utf-8", errors="replace")


def extract_event_type(raw_body: bytes | memoryview) -> str:
    try:
        data = json.loads(decode_payload(raw_body))
        if isinstance(data, dict):
            return str(data.get("event", ""))
    except Exception:
        pass
    return ""


def fmt_dt(val) -> str:
    return val.strftime("%Y-%m-%d %H:%M:%S UTC") if val else "-"


def call_mock(path: str, method: str = "GET") -> tuple[dict | None, str | None]:
    req = urllib.request.Request(f"{MOCK_URL}{path}", method=method)
    try:
        with urllib.request.urlopen(req, timeout=2) as resp:
            return json.loads(resp.read().decode("utf-8")), None
    except (urllib.error.URLError, OSError, ValueError) as exc:
        return None, f"Mock unreachable ({exc})"


@asynccontextmanager
async def lifespan(_: FastAPI):
    global redis_client
    init_db()
    redis_client = get_async_redis()
    try:
        yield
    finally:
        if redis_client is not None:
            await redis_client.aclose()


app = FastAPI(title="HookRelay", lifespan=lifespan)


async def get_endpoint_config(conn, endpoint_id: int) -> tuple[str, str] | None:
    key = f"endpoint:{endpoint_id}"
    if redis_client is not None:
        try:
            cached = await redis_client.get(key)
            if cached:
                data = json.loads(cached)
                return data["target_url"], data["secret"]
        except Exception:
            pass

    row = await (
        await conn.execute(
            "SELECT target_url, secret FROM endpoints WHERE id = %s",
            (endpoint_id,),
        )
    ).fetchone()
    if row is None:
        return None

    target_url, secret = row
    if redis_client is not None:
        try:
            await redis_client.set(
                key,
                json.dumps({"target_url": target_url, "secret": secret}),
                ex=ENDPOINT_CACHE_TTL,
            )
        except Exception:
            pass
    return target_url, secret


async def check_rate_limit(endpoint_id: int) -> int | None:
    if redis_client is None or RATE_WINDOW <= 0:
        return None
    window_id = int(time.time()) // RATE_WINDOW
    key = f"ratelimit:{endpoint_id}:{window_id}"
    try:
        current, ttl = await redis_client.eval(RATE_LIMIT_LUA, 1, key, RATE_WINDOW)
        if int(current) > RATE_LIMIT:
            return max(1, int(ttl) if ttl and int(ttl) > 0 else RATE_WINDOW)
    except Exception:
        pass
    return None


@app.post("/webhooks/{endpoint_id}")
async def receive_webhook(endpoint_id: int, request: Request):
    raw_body = await request.body()
    signature = request.headers.get("x-razorpay-signature", "")
    provider_event_id = request.headers.get("x-razorpay-event-id", "")

    async with await psycopg.AsyncConnection.connect(DATABASE_URL) as conn:
        cfg = await get_endpoint_config(conn, endpoint_id)
        if cfg is None:
            raise HTTPException(status_code=404, detail="Endpoint not found")

        _, secret = cfg
        expected = hmac.new(
            secret.encode("utf-8"),
            raw_body,
            hashlib.sha256,
        ).hexdigest()
        if not signature or not hmac.compare_digest(expected, signature):
            raise HTTPException(status_code=401, detail="Invalid signature")

        retry_after = await check_rate_limit(endpoint_id)
        if retry_after is not None:
            raise HTTPException(
                status_code=429,
                detail="Rate limit exceeded",
                headers={"Retry-After": str(retry_after)},
            )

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


@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard():
    counts = {"pending": 0, "queued": 0, "delivered": 0, "dead": 0}
    async with await psycopg.AsyncConnection.connect(DATABASE_URL) as conn:
        for status_val, cnt in await (
            await conn.execute("SELECT status, COUNT(*) FROM events GROUP BY status")
        ).fetchall():
            if status_val in counts:
                counts[status_val] = cnt

        rows = await (
            await conn.execute(
                """
                SELECT id, provider_event_id, raw_body, status, attempts, created_at
                FROM events
                ORDER BY id DESC
                LIMIT 50
                """
            )
        ).fetchall()

    stats_html = "".join(
        f"<span>{html.escape(k)}: {v}</span>" for k, v in counts.items()
    )
    rows_html = "".join(
        "<tr>"
        f"<td>{eid}</td>"
        f"<td>{html.escape(peid)}</td>"
        f"<td>{html.escape(extract_event_type(raw_body))}</td>"
        f"<td>{html.escape(status_val)}</td>"
        f"<td>{attempts}</td>"
        f"<td>{html.escape(fmt_dt(created_at))}</td>"
        f"<td><a href='/events/{eid}'>View</a></td>"
        "</tr>"
        for eid, peid, raw_body, status_val, attempts, created_at in rows
    )
    body = (
        f"<h1>Dashboard</h1>"
        f"<p class='stats'>{stats_html}</p>"
        f"<table><thead><tr>"
        f"<th>ID</th><th>Provider Event ID</th><th>Type</th>"
        f"<th>Status</th><th>Attempts</th><th>Created</th><th></th>"
        f"</tr></thead><tbody>{rows_html}</tbody></table>"
    )
    return render_page("Dashboard - HookRelay", body, refresh=3)


@app.get("/events/{event_id}", response_class=HTMLResponse)
async def event_detail(event_id: int):
    async with await psycopg.AsyncConnection.connect(DATABASE_URL) as conn:
        row = await (
            await conn.execute(
                """
                SELECT id, provider_event_id, raw_body, headers, status, attempts, last_error, next_attempt_at
                FROM events
                WHERE id = %s
                """,
                (event_id,),
            )
        ).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Event not found")

    eid, peid, raw_body, headers, status_val, attempts, last_error, next_attempt_at = row
    payload_text = decode_payload(raw_body)
    try:
        payload_text = json.dumps(json.loads(payload_text), indent=2)
    except Exception:
        pass
    headers_text = json.dumps(headers, indent=2) if isinstance(headers, dict) else str(headers)

    replay_html = ""
    if status_val in ("dead", "delivered"):
        replay_html = (
            f"<form method='post' action='/events/{eid}/replay' style='margin:12px 0'>"
            "<button type='submit'>Replay</button></form>"
        )

    body = (
        f"<h1>Event {eid}</h1>"
        f"<p><strong>Provider Event ID:</strong> {html.escape(peid)}</p>"
        f"<p><strong>Status:</strong> {html.escape(status_val)} | "
        f"<strong>Attempts:</strong> {attempts} | "
        f"<strong>Next Attempt:</strong> {html.escape(fmt_dt(next_attempt_at))}</p>"
        f"<p><strong>Last Error:</strong> {html.escape(last_error) if last_error else '-'}</p>"
        f"{replay_html}"
        f"<h3>Payload</h3><pre>{html.escape(payload_text)}</pre>"
        f"<h3>Headers</h3><pre>{html.escape(headers_text)}</pre>"
    )
    return render_page(f"Event {eid} - HookRelay", body)


@app.post("/events/{event_id}/replay")
async def replay_event(event_id: int):
    async with await psycopg.AsyncConnection.connect(DATABASE_URL) as conn:
        async with conn.transaction():
            row = await (
                await conn.execute(
                    """
                    UPDATE events
                    SET status = 'pending',
                        attempts = 0,
                        next_attempt_at = NOW(),
                        last_error = NULL,
                        updated_at = NOW()
                    WHERE id = %s AND status IN ('dead', 'delivered')
                    RETURNING id
                    """,
                    (event_id,),
                )
            ).fetchone()
            if row is not None:
                return RedirectResponse(url=f"/events/{event_id}", status_code=303)
            exists = await (
                await conn.execute("SELECT 1 FROM events WHERE id = %s", (event_id,))
            ).fetchone()

    if exists is None:
        raise HTTPException(status_code=404, detail="Event not found")
    raise HTTPException(status_code=409, detail="Event can only be replayed when dead or delivered")


@app.get("/api/events")
async def api_list_events(
    status: str | None = None,
    limit: int = Query(default=50, ge=1, le=100),
):
    async with await psycopg.AsyncConnection.connect(DATABASE_URL) as conn:
        if status:
            rows = await (
                await conn.execute(
                    """
                    SELECT id, endpoint_id, provider_event_id, raw_body, status,
                           attempts, next_attempt_at, last_error, created_at, updated_at
                    FROM events
                    WHERE status = %s
                    ORDER BY id DESC
                    LIMIT %s
                    """,
                    (status, limit),
                )
            ).fetchall()
        else:
            rows = await (
                await conn.execute(
                    """
                    SELECT id, endpoint_id, provider_event_id, raw_body, status,
                           attempts, next_attempt_at, last_error, created_at, updated_at
                    FROM events
                    ORDER BY id DESC
                    LIMIT %s
                    """,
                    (limit,),
                )
            ).fetchall()

    return [
        {
            "id": r[0],
            "endpoint_id": r[1],
            "provider_event_id": r[2],
            "event_type": extract_event_type(r[3]),
            "status": r[4],
            "attempts": r[5],
            "next_attempt_at": r[6].isoformat() if r[6] else None,
            "last_error": r[7],
            "created_at": r[8].isoformat() if r[8] else None,
            "updated_at": r[9].isoformat() if r[9] else None,
        }
        for r in rows
    ]


@app.get("/api/events/{event_id}")
async def api_event_detail(event_id: int):
    async with await psycopg.AsyncConnection.connect(DATABASE_URL) as conn:
        row = await (
            await conn.execute(
                """
                SELECT id, endpoint_id, provider_event_id, raw_body, headers, status,
                       attempts, next_attempt_at, last_error, created_at, updated_at
                FROM events
                WHERE id = %s
                """,
                (event_id,),
            )
        ).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Event not found")

    raw_text = decode_payload(row[3])
    try:
        payload: object = json.loads(raw_text)
    except Exception:
        payload = raw_text

    return {
        "id": row[0],
        "endpoint_id": row[1],
        "provider_event_id": row[2],
        "payload": payload,
        "headers": row[4],
        "status": row[5],
        "attempts": row[6],
        "next_attempt_at": row[7].isoformat() if row[7] else None,
        "last_error": row[8],
        "created_at": row[9].isoformat() if row[9] else None,
        "updated_at": row[10].isoformat() if row[10] else None,
    }


@app.get("/simulator", response_class=HTMLResponse)
async def simulator(msg: str | None = None, error: str | None = None):
    data, mock_err = await asyncio.to_thread(call_mock, "/mode")
    mode_text = data.get("mode", "unknown") if data else "unreachable"

    notice = ""
    if error:
        notice += f"<p class='err'>{html.escape(error)}</p>"
    if mock_err:
        notice += f"<p class='err'>{html.escape(mock_err)}</p>"
    if msg:
        notice += f"<p class='msg'>{html.escape(msg)}</p>"

    buttons = "".join(
        f"<form method='post' action='/simulator/mode/{m}' style='display:inline'>"
        f"<button type='submit'>{m}</button></form>"
        for m in ("up", "down", "slow")
    )
    body = (
        f"<h1>Simulator</h1>"
        f"{notice}"
        f"<p><strong>Mock mode:</strong> {html.escape(str(mode_text))}</p>"
        f"<p>{buttons}</p>"
        f"<form method='post' action='/simulator/send' style='margin-top:16px'>"
        f"<button type='submit'>Send test event</button></form>"
    )
    return render_page("Simulator - HookRelay", body)


@app.post("/simulator/mode/{new_mode}")
async def simulator_set_mode(new_mode: Literal["up", "down", "slow"]):
    _, mock_err = await asyncio.to_thread(call_mock, f"/mode/{new_mode}", "POST")
    if mock_err:
        q = urllib.parse.urlencode({"error": mock_err})
        return RedirectResponse(url=f"/simulator?{q}", status_code=303)
    q = urllib.parse.urlencode({"msg": f"Mock mode set to {new_mode}"})
    return RedirectResponse(url=f"/simulator?{q}", status_code=303)


def send_signed_webhook_http(body: bytes, headers: dict[str, str]) -> int:
    req = urllib.request.Request(
        f"{API_SELF_URL}/webhooks/1",
        data=body,
        method="POST",
        headers=headers,
    )
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status
    except urllib.error.HTTPError as exc:
        return exc.code


@app.post("/simulator/send")
async def simulator_send():
    event_id, raw_body, headers = build_signed_event()
    try:
        status_code = await asyncio.to_thread(send_signed_webhook_http, raw_body, headers)
    except (urllib.error.URLError, OSError) as exc:
        q = urllib.parse.urlencode({"error": f"Failed to send {event_id}: {exc}"})
        return RedirectResponse(url=f"/simulator?{q}", status_code=303)

    q = urllib.parse.urlencode({"msg": f"Sent {event_id} (HTTP {status_code})"})
    return RedirectResponse(url=f"/simulator?{q}", status_code=303)
