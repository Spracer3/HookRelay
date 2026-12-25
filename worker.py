import json
import os
import time
import urllib.error
import urllib.request

import pika
import pika.exceptions
import psycopg

from db import DATABASE_URL, init_db

RABBITMQ_URL = os.environ.get(
    "RABBITMQ_URL",
    "amqp://guest:guest@rabbitmq:5672/%2F",
)
QUEUE_NAME = "events"
DEAD_QUEUE_NAME = "events.dead"
HTTP_TIMEOUT = 5
MAX_ATTEMPTS = 5
RECONNECT_DELAY = 2.0


def connect_rabbitmq():
    conn = pika.BlockingConnection(pika.URLParameters(RABBITMQ_URL))
    consume_ch = conn.channel()
    consume_ch.queue_declare(queue=QUEUE_NAME, durable=True)
    consume_ch.basic_qos(prefetch_count=1)

    dlq_ch = conn.channel()
    dlq_ch.queue_declare(queue=DEAD_QUEUE_NAME, durable=True)
    dlq_ch.confirm_delivery()
    return conn, consume_ch, dlq_ch


def close_quietly(conn) -> None:
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass


def deliver_webhook(target_url: str, raw_body: bytes, headers: dict) -> tuple[bool, str | None]:
    lower_headers = {k.lower(): v for k, v in (headers or {}).items()}
    out_headers = {}
    for src, dst in (
        ("content-type", "Content-Type"),
        ("x-razorpay-signature", "X-Razorpay-Signature"),
        ("x-razorpay-event-id", "x-razorpay-event-id"),
    ):
        if src in lower_headers:
            out_headers[dst] = lower_headers[src]

    req = urllib.request.Request(
        target_url,
        data=bytes(raw_body),
        method="POST",
        headers=out_headers,
    )
    try:
        with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as resp:
            if 200 <= resp.status < 300:
                return True, None
            return False, f"HTTP {resp.status}"
    except urllib.error.HTTPError as exc:
        return False, f"HTTP {exc.code}"
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        return False, str(exc)


def process_message(db_conn, dlq_ch, event_id: int) -> None:
    with db_conn.transaction():
        row = db_conn.execute(
            """
            SELECT e.raw_body, e.headers, e.status, e.attempts, ep.target_url
            FROM events e
            JOIN endpoints ep ON ep.id = e.endpoint_id
            WHERE e.id = %s
            FOR UPDATE OF e
            """,
            (event_id,),
        ).fetchone()

        if row is None or row[2] != "queued":
            return

        raw_body, headers, _, attempts, target_url = row
        ok, error_msg = deliver_webhook(target_url, raw_body, headers)
        new_attempts = attempts + 1

        if ok:
            db_conn.execute(
                """
                UPDATE events
                SET status = 'delivered',
                    attempts = %s,
                    last_error = NULL,
                    updated_at = NOW()
                WHERE id = %s
                """,
                (new_attempts, event_id),
            )
        elif new_attempts < MAX_ATTEMPTS:
            delay_seconds = 2 * (2 ** (new_attempts - 1))
            db_conn.execute(
                """
                UPDATE events
                SET status = 'pending',
                    attempts = %s,
                    last_error = %s,
                    next_attempt_at = NOW() + (%s * INTERVAL '1 second'),
                    updated_at = NOW()
                WHERE id = %s
                """,
                (new_attempts, error_msg, delay_seconds, event_id),
            )
        else:
            dlq_ch.basic_publish(
                exchange="",
                routing_key=DEAD_QUEUE_NAME,
                body=json.dumps({"event_id": event_id}).encode("utf-8"),
                properties=pika.BasicProperties(
                    delivery_mode=pika.DeliveryMode.Persistent,
                    content_type="application/json",
                ),
            )
            db_conn.execute(
                """
                UPDATE events
                SET status = 'dead',
                    attempts = %s,
                    last_error = %s,
                    updated_at = NOW()
                WHERE id = %s
                """,
                (new_attempts, error_msg, event_id),
            )


def run() -> None:
    initialized = False
    db_conn = None
    rmq_conn = None
    consume_ch = None
    dlq_ch = None

    while True:
        try:
            if not initialized:
                init_db()
                initialized = True

            if db_conn is None or db_conn.closed:
                db_conn = psycopg.connect(DATABASE_URL)

            if (
                rmq_conn is None
                or rmq_conn.is_closed
                or consume_ch is None
                or consume_ch.is_closed
                or dlq_ch is None
                or dlq_ch.is_closed
            ):
                close_quietly(rmq_conn)
                rmq_conn, consume_ch, dlq_ch = connect_rabbitmq()

            for method, _, body in consume_ch.consume(
                QUEUE_NAME,
                auto_ack=False,
                inactivity_timeout=1.0,
            ):
                if method is None:
                    continue
                payload = json.loads(body.decode("utf-8"))
                process_message(db_conn, dlq_ch, int(payload["event_id"]))
                consume_ch.basic_ack(delivery_tag=method.delivery_tag)

        except (pika.exceptions.AMQPError, OSError) as exc:
            print(f"RabbitMQ error: {exc}; reconnecting...", flush=True)
            close_quietly(rmq_conn)
            rmq_conn = None
            consume_ch = None
            dlq_ch = None
            time.sleep(RECONNECT_DELAY)
        except psycopg.Error as exc:
            print(f"Postgres error: {exc}; reconnecting...", flush=True)
            close_quietly(db_conn)
            db_conn = None
            close_quietly(rmq_conn)
            rmq_conn = None
            consume_ch = None
            dlq_ch = None
            time.sleep(RECONNECT_DELAY)


if __name__ == "__main__":
    run()
