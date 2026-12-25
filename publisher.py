import json
import os
import time

import pika
import pika.exceptions
import psycopg

from db import DATABASE_URL, init_db

RABBITMQ_URL = os.environ.get(
    "RABBITMQ_URL",
    "amqp://guest:guest@rabbitmq:5672/%2F",
)
QUEUE_NAME = "events"
POLL_INTERVAL = 0.5
RECONNECT_DELAY = 2.0
BATCH_SIZE = 50


def connect_rabbitmq():
    conn = pika.BlockingConnection(pika.URLParameters(RABBITMQ_URL))
    ch = conn.channel()
    ch.queue_declare(queue=QUEUE_NAME, durable=True)
    ch.confirm_delivery()
    return conn, ch


def close_quietly(conn) -> None:
    if conn is not None:
        try:
            conn.close()
        except Exception:
            pass


def run() -> None:
    initialized = False
    db_conn = None
    rmq_conn = None
    channel = None

    while True:
        try:
            if not initialized:
                init_db()
                initialized = True

            if db_conn is None or db_conn.closed:
                db_conn = psycopg.connect(DATABASE_URL)

            if rmq_conn is None or rmq_conn.is_closed or channel is None or channel.is_closed:
                close_quietly(rmq_conn)
                rmq_conn, channel = connect_rabbitmq()

            with db_conn.transaction():
                rows = db_conn.execute(
                    """
                    SELECT id
                    FROM events
                    WHERE status = 'pending' AND (next_attempt_at IS NULL OR next_attempt_at <= NOW())
                    ORDER BY id
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                    """,
                    (BATCH_SIZE,),
                ).fetchall()

                if rows:
                    event_ids = [r[0] for r in rows]
                    props = pika.BasicProperties(
                        delivery_mode=pika.DeliveryMode.Persistent,
                        content_type="application/json",
                    )
                    for event_id in event_ids:
                        channel.basic_publish(
                            exchange="",
                            routing_key=QUEUE_NAME,
                            body=json.dumps({"event_id": event_id}).encode("utf-8"),
                            properties=props,
                        )

                    db_conn.execute(
                        """
                        UPDATE events
                        SET status = 'queued', updated_at = NOW()
                        WHERE id = ANY(%s)
                        """,
                        (event_ids,),
                    )
                    continue

            rmq_conn.process_data_events(time_limit=0)
            time.sleep(POLL_INTERVAL)

        except (pika.exceptions.AMQPError, OSError) as exc:
            print(f"RabbitMQ error: {exc}; reconnecting...", flush=True)
            close_quietly(rmq_conn)
            rmq_conn = None
            channel = None
            time.sleep(RECONNECT_DELAY)
        except psycopg.Error as exc:
            print(f"Postgres error: {exc}; reconnecting...", flush=True)
            close_quietly(db_conn)
            db_conn = None
            time.sleep(RECONNECT_DELAY)


if __name__ == "__main__":
    run()
