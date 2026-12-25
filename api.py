import asyncio
from collections import Counter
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

from db import (
    DATABASE_READ_URL,
    DATABASE_URL,
    ENDPOINT_CACHE_TTL,
    HOSTNAME,
    get_async_redis,
    incr_stat_async,
    init_db,
    log_activity_async,
)
from send import build_signed_event

MOCK_URL = os.environ.get("MOCK_URL", "http://mock:9000").rstrip("/")
SELF_URL = os.environ.get(
    "SELF_URL", os.environ.get("API_SELF_URL", "http://localhost:8000")
).rstrip("/")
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
    "body{font-family:system-ui,sans-serif;max-width:1080px;margin:20px auto;padding:0 16px;color:#111}"
    "nav{margin-bottom:14px;padding-bottom:8px;border-bottom:1px solid #ddd}"
    "nav a{margin-right:12px;text-decoration:none;color:#0366d6}"
    "table{width:100%;border-collapse:collapse;font-size:13px;margin-bottom:16px}"
    "th,td{text-align:left;padding:5px 8px;border-bottom:1px solid #eee}"
    "pre{background:#f6f8fa;padding:10px;overflow-x:auto;font-size:13px}"
    "button{padding:5px 10px;cursor:pointer;margin:2px 4px 2px 0}"
    ".flow{display:flex;flex-wrap:wrap;gap:6px;align-items:center;margin:10px 0}"
    ".box{border:1px solid #ccc;border-radius:4px;padding:6px 10px;background:#f8f9fa;font-size:13px}"
    ".grid{display:grid;grid-template-columns:1fr 1fr;gap:12px;margin:12px 0}"
    ".panel{border:1px solid #ddd;border-radius:4px;padding:10px;font-size:13px}"
    ".red{background:#fdecea;color:#900}.amber{background:#fff8e1;color:#8a5300}"
    ".err{color:#b00020;font-weight:600}.msg{color:#0a662a;font-weight:600}"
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
    while True:
        try:
            init_db()
            break
        except (psycopg.Error, OSError) as exc:
            print(f"Waiting for Postgres: {exc}", flush=True)
            await asyncio.sleep(2)
    redis_client = get_async_redis()
    try:
        yield
    finally:
        if redis_client is not None:
            await redis_client.aclose()


app = FastAPI(title="HookRelay", lifespan=lifespan)


@app.middleware("http")
async def add_served_by_header(request: Request, call_next):
    response = await call_next(request)
    response.headers["X-Served-By"] = HOSTNAME
    return response


@app.get("/health")
async def health():
    return {"status": "ok"}


async def get_read_db_mode() -> str:
    if redis_client is not None:
        try:
            val = await redis_client.get("read_db_mode")
            if val in ("primary", "replica"):
                return val
        except Exception:
            pass
    return "replica"


async def fetch_read_query(query: str, params: tuple = (), fetch_one: bool = False):
    use_replica = (
        DATABASE_READ_URL != DATABASE_URL and await get_read_db_mode() == "replica"
    )
    if use_replica:
        try:
            async with await psycopg.AsyncConnection.connect(
                DATABASE_READ_URL, connect_timeout=2
            ) as conn:
                cur = await conn.execute(query, params)
                res = await cur.fetchone() if fetch_one else await cur.fetchall()
                if not fetch_one or res is not None:
                    return res, "replica"
        except Exception:
            pass

    async with await psycopg.AsyncConnection.connect(
        DATABASE_URL, connect_timeout=2
    ) as conn:
        cur = await conn.execute(query, params)
        res = await cur.fetchone() if fetch_one else await cur.fetchall()
        return res, "primary"


async def read_dashboard_data():
    counts = {"pending": 0, "queued": 0, "delivered": 0, "dead": 0}
    use_replica = (
        DATABASE_READ_URL != DATABASE_URL and await get_read_db_mode() == "replica"
    )
    urls = (
        [(DATABASE_READ_URL, "replica"), (DATABASE_URL, "primary")]
        if use_replica
        else [(DATABASE_URL, "primary")]
    )
    last_exc = None
    for url, source in urls:
        try:
            async with await psycopg.AsyncConnection.connect(
                url, connect_timeout=2
            ) as conn:
                for status_val, cnt in await (
                    await conn.execute(
                        "SELECT status, COUNT(*) FROM events GROUP BY status"
                    )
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
                return counts, rows, source
        except Exception as exc:
            last_exc = exc
            counts = {"pending": 0, "queued": 0, "delivered": 0, "dead": 0}
    raise last_exc


async def get_endpoint_config(conn, endpoint_id: int) -> tuple[str, str, str] | None:
    key = f"endpoint:{endpoint_id}"
    cache_status = "bypassed"
    if redis_client is not None:
        try:
            cached = await redis_client.get(key)
            if cached:
                await incr_stat_async(redis_client, "cache_hit")
                data = json.loads(cached)
                return data["target_url"], data["secret"], "hit"
            await incr_stat_async(redis_client, "cache_miss")
            cache_status = "miss"
        except Exception:
            cache_status = "bypassed"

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
    return target_url, secret, cache_status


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

        _, secret, cache_status = cfg
        expected = hmac.new(
            secret.encode("utf-8"),
            raw_body,
            hashlib.sha256,
        ).hexdigest()
        if not signature or not hmac.compare_digest(expected, signature):
            await incr_stat_async(redis_client, "bad_signature")
            await log_activity_async(
                redis_client, "ok", f"Bad signature on endpoint {endpoint_id}"
            )
            raise HTTPException(status_code=401, detail="Invalid signature")

        retry_after = await check_rate_limit(endpoint_id)
        if retry_after is not None:
            await incr_stat_async(redis_client, "rate_limited")
            await log_activity_async(
                redis_client, "red", f"429 rate limited on endpoint {endpoint_id}"
            )
            raise HTTPException(
                status_code=429,
                detail="Rate limit exceeded",
                headers={"Retry-After": str(retry_after)},
            )

        if not provider_event_id:
            raise HTTPException(status_code=400, detail="Missing x-razorpay-event-id")

        headers_json = json.dumps(dict(request.headers))
        async with conn.transaction():
            inserted = await (
                await conn.execute(
                    """
                    INSERT INTO events (
                        endpoint_id, provider_event_id, raw_body, headers, status, next_attempt_at
                    )
                    VALUES (%s, %s, %s, %s::jsonb, 'pending', NOW())
                    ON CONFLICT (endpoint_id, provider_event_id) DO NOTHING
                    RETURNING id
                    """,
                    (endpoint_id, provider_event_id, raw_body, headers_json),
                )
            ).fetchone()

        if inserted is not None:
            await incr_stat_async(redis_client, "accepted")
            await log_activity_async(
                redis_client, "ok", f"Accepted {provider_event_id} (cache {cache_status})"
            )
        else:
            await incr_stat_async(redis_client, "duplicate")
            await log_activity_async(
                redis_client, "ok", f"Duplicate {provider_event_id}"
            )

    return {"status": "ok"}


@app.get("/dashboard", response_class=HTMLResponse)
async def dashboard(demo: str | None = None, msg: str | None = None, error: str | None = None):
    counts, rows, db_source = await read_dashboard_data()

    mock_data, _ = await asyncio.to_thread(call_mock, "/mode")
    mock_mode = mock_data.get("mode", "unknown") if mock_data else "unreachable"

    redis_up = False
    stats: dict[str, int] = {
        k: 0
        for k in (
            "accepted",
            "duplicate",
            "bad_signature",
            "rate_limited",
            "cache_hit",
            "cache_miss",
        )
    }
    rl_used: int | str = "-"
    now = int(time.time())
    rl_reset = RATE_WINDOW - (now % RATE_WINDOW) if RATE_WINDOW > 0 else 0
    activity_entries: list[dict] = []

    if redis_client is not None:
        try:
            await redis_client.ping()
            redis_up = True
            raw_stats = await redis_client.hgetall("stats")
            for k in stats:
                if k in raw_stats:
                    stats[k] = int(raw_stats[k])
            if RATE_WINDOW > 0:
                rl_val = await redis_client.get(f"ratelimit:1:{now // RATE_WINDOW}")
                rl_used = int(rl_val) if rl_val else 0
            raw_logs = await redis_client.lrange("activity_log", 0, 29)
            for item in raw_logs:
                try:
                    activity_entries.append(json.loads(item))
                except Exception:
                    pass
        except Exception:
            redis_up = False

    redis_banner = (
        f"<span class='msg'>Redis: up</span> | Served by: <code>{html.escape(HOSTNAME)}</code> | Reads from: <strong>{html.escape(db_source)}</strong>"
        if redis_up
        else f"<span class='err'>Redis: down — Cache and rate limit bypassed (fail open)</span> | Served by: <code>{html.escape(HOSTNAME)}</code> | Reads from: <strong>{html.escape(db_source)}</strong>"
    )
    flow_html = (
        "<div class='flow'>"
        "<div class='box'>Sender</div><span>&rarr;</span>"
        "<div class='box'>API</div><span>&rarr;</span>"
        f"<div class='box'>PostgreSQL<br><small>pending: {counts['pending']}</small></div><span>&rarr;</span>"
        "<div class='box'>Publisher</div><span>&rarr;</span>"
        f"<div class='box'>RabbitMQ<br><small>queued: {counts['queued']}</small></div><span>&rarr;</span>"
        "<div class='box'>Worker</div><span>&rarr;</span>"
        f"<div class='box'>Merchant ({html.escape(str(mock_mode))})<br><small>delivered: {counts['delivered']}</small></div>"
        f"<div class='box red' style='margin-left:8px'>Dead<br><small>{counts['dead']}</small></div>"
        "</div>"
        f"<p>{redis_banner}</p>"
    )

    notices = ""
    if demo:
        notices += f"<p class='msg'>Demo response codes: {html.escape(demo)}</p>"
    if msg:
        notices += f"<p class='msg'>{html.escape(msg)}</p>"
    if error:
        notices += f"<p class='err'>{html.escape(error)}</p>"

    demo_buttons = (
        "<form method='post' action='/dashboard/demo/one' style='display:inline'><button type='submit'>Send 1</button></form>"
        "<form method='post' action='/dashboard/demo/duplicate' style='display:inline'><button type='submit'>Send duplicate</button></form>"
        "<form method='post' action='/dashboard/demo/bad_sig' style='display:inline'><button type='submit'>Send bad signature</button></form>"
        "<form method='post' action='/dashboard/demo/burst30' style='display:inline'><button type='submit'>Send burst of 30</button></form>"
    )
    mock_buttons = "".join(
        f"<form method='post' action='/simulator/mode/{m}?next=/dashboard' style='display:inline'>"
        f"<button type='submit'>Mock {m}</button></form>"
        for m in ("up", "down", "slow")
    )
    clear_button = (
        "<form method='post' action='/dashboard/clear' style='display:inline;margin-left:8px' "
        "onsubmit=\"return confirm('Clear delivered and dead events, stats, and activity log?')\">"
        "<button type='submit'>Clear finished events</button></form>"
    )
    next_db = "primary" if db_source == "replica" else "replica"
    db_toggle = (
        f"<form method='post' action='/dashboard/read-db/{next_db}' style='display:inline;margin-left:8px'>"
        f"<button type='submit'>Switch reads to {next_db}</button></form>"
    )

    stats_panel = (
        "<div class='panel'><strong>Redis Stats</strong><br>"
        f"Accepted: {stats['accepted']} | Duplicate: {stats['duplicate']} | "
        f"Bad sig: {stats['bad_signature']} | Rate limited: {stats['rate_limited']}<br>"
        f"Cache hit: {stats['cache_hit']} | Cache miss: {stats['cache_miss']}"
        "</div>"
    )
    rl_panel = (
        "<div class='panel'><strong>Rate Limit (endpoint 1)</strong><br>"
        f"Window usage: {rl_used} / {RATE_LIMIT} | "
        f"Resets in: {rl_reset}s | Total blocked: {stats['rate_limited']}"
        "</div>"
    )

    log_rows = "".join(
        f"<tr class='{html.escape(e.get('level', '')) if e.get('level') in ('red', 'amber') else ''}'>"
        f"<td>{html.escape(str(e.get('time', '')))}</td>"
        f"<td>{html.escape(str(e.get('host', '')))}</td>"
        f"<td>{html.escape(str(e.get('msg', '')))}</td>"
        "</tr>"
        for e in activity_entries
    )
    log_html = (
        "<h3>Activity Log (last 30)</h3>"
        "<table><thead><tr><th>Time</th><th>Host</th><th>Message</th></tr></thead>"
        f"<tbody>{log_rows}</tbody></table>"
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
        f"{flow_html}"
        f"{notices}"
        f"<div>{demo_buttons}{mock_buttons}{db_toggle}{clear_button}</div>"
        f"<div class='grid'>{stats_panel}{rl_panel}</div>"
        f"{log_html}"
        f"<h3>Latest 50 Events</h3>"
        f"<table><thead><tr>"
        f"<th>ID</th><th>Provider Event ID</th><th>Type</th>"
        f"<th>Status</th><th>Attempts</th><th>Created</th><th></th>"
        f"</tr></thead><tbody>{rows_html}</tbody></table>"
    )
    return render_page("Dashboard - HookRelay", body, refresh=3)


@app.get("/events/{event_id}", response_class=HTMLResponse)
async def event_detail(event_id: int):
    row, _ = await fetch_read_query(
        """
        SELECT id, provider_event_id, raw_body, headers, status, attempts, last_error, next_attempt_at
        FROM events
        WHERE id = %s
        """,
        (event_id,),
        fetch_one=True,
    )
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
                await log_activity_async(redis_client, "ok", f"Event {event_id} replayed")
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
    if status:
        rows, _ = await fetch_read_query(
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
    else:
        rows, _ = await fetch_read_query(
            """
            SELECT id, endpoint_id, provider_event_id, raw_body, status,
                   attempts, next_attempt_at, last_error, created_at, updated_at
            FROM events
            ORDER BY id DESC
            LIMIT %s
            """,
            (limit,),
        )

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
    row, _ = await fetch_read_query(
        """
        SELECT id, endpoint_id, provider_event_id, raw_body, headers, status,
               attempts, next_attempt_at, last_error, created_at, updated_at
        FROM events
        WHERE id = %s
        """,
        (event_id,),
        fetch_one=True,
    )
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
async def simulator_set_mode(
    new_mode: Literal["up", "down", "slow"],
    next: str = "/simulator",
):
    target = next if next in ("/dashboard", "/simulator") else "/simulator"
    _, mock_err = await asyncio.to_thread(call_mock, f"/mode/{new_mode}", "POST")
    if mock_err:
        q = urllib.parse.urlencode({"error": mock_err})
        return RedirectResponse(url=f"{target}?{q}", status_code=303)
    q = urllib.parse.urlencode({"msg": f"Mock mode set to {new_mode}"})
    return RedirectResponse(url=f"{target}?{q}", status_code=303)


def send_signed_webhook_http(body: bytes, headers: dict[str, str]) -> int:
    req_headers = {**headers, "Connection": "close"}
    req = urllib.request.Request(
        f"{SELF_URL}/webhooks/1",
        data=body,
        method="POST",
        headers=req_headers,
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


def _run_demo_batch(action: Literal["one", "duplicate", "bad_sig", "burst30"]) -> Counter:
    codes: Counter = Counter()
    if action == "one":
        _, body, headers = build_signed_event()
        codes[send_signed_webhook_http(body, headers)] += 1
    elif action == "duplicate":
        eid, body, headers = build_signed_event()
        codes[send_signed_webhook_http(body, headers)] += 1
        _, body2, headers2 = build_signed_event(event_id=eid)
        codes[send_signed_webhook_http(body2, headers2)] += 1
    elif action == "bad_sig":
        _, body, headers = build_signed_event(bad_signature=True)
        codes[send_signed_webhook_http(body, headers)] += 1
    elif action == "burst30":
        for i in range(30):
            _, body, headers = build_signed_event(seq=i + 1)
            codes[send_signed_webhook_http(body, headers)] += 1
    return codes


@app.post("/dashboard/demo/{action}")
async def dashboard_demo(action: Literal["one", "duplicate", "bad_sig", "burst30"]):
    try:
        codes = await asyncio.to_thread(_run_demo_batch, action)
    except (urllib.error.URLError, OSError) as exc:
        q = urllib.parse.urlencode({"error": f"Demo request failed: {exc}"})
        return RedirectResponse(url=f"/dashboard?{q}", status_code=303)

    summary = ", ".join(f"{code}: {cnt}" for code, cnt in sorted(codes.items()))
    q = urllib.parse.urlencode({"demo": summary})
    return RedirectResponse(url=f"/dashboard?{q}", status_code=303)


@app.post("/dashboard/clear")
async def dashboard_clear():
    async with await psycopg.AsyncConnection.connect(DATABASE_URL) as conn:
        async with conn.transaction():
            await conn.execute("DELETE FROM events WHERE status IN ('delivered', 'dead')")

    if redis_client is not None:
        try:
            await redis_client.delete("stats", "activity_log")
        except Exception:
            pass

    q = urllib.parse.urlencode({"msg": "Cleared finished events, stats, and activity log"})
    return RedirectResponse(url=f"/dashboard?{q}", status_code=303)


@app.post("/dashboard/read-db/{target}")
async def dashboard_read_db(target: Literal["primary", "replica"]):
    if redis_client is not None:
        try:
            await redis_client.set("read_db_mode", target)
        except Exception:
            pass
    q = urllib.parse.urlencode({"msg": f"Reads switched to {target}"})
    return RedirectResponse(url=f"/dashboard?{q}", status_code=303)
