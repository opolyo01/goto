import os

from psycopg.rows import dict_row
from psycopg.types.json import Json
from psycopg_pool import AsyncConnectionPool

from shared_runtime.db_support import ensure_runtime_schema, publish_outbox_batch as publish_outbox_batch_shared
from shared_runtime.db_support import queue_outbox_message

from .constants import CANCELLABLE_STAGES, EVENTS_TOPIC, ORDERS_TOPIC
from .order_ingress import IdempotencyConflictError

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/orders")

pool = AsyncConnectionPool(
    DATABASE_URL, min_size=2, max_size=10, kwargs={"row_factory": dict_row, "autocommit": True}, open=False
)


async def init_pool():
    await pool.open(wait=True)
    await ensure_schema()


async def ensure_schema():
    await ensure_runtime_schema(pool)


async def close_pool():
    await pool.close()


async def _get_order_with_conn(conn, order_id):
    cur = await conn.execute("SELECT * FROM orders WHERE id = %s", (order_id,))
    return await cur.fetchone()


async def _get_request_record_with_conn(conn, ingress_key: str):
    cur = await conn.execute(
        "SELECT idempotency_key, request_hash, order_id FROM order_requests WHERE idempotency_key = %s FOR UPDATE",
        (ingress_key,),
    )
    return await cur.fetchone()


def _order_payload_matches_row(order, customer_id, restaurant_id, items, total_cents) -> bool:
    if not order:
        return False
    return (
        order["customer_id"] == customer_id
        and order["restaurant_id"] == restaurant_id
        and order["items"] == items
        and order["total_cents"] == total_cents
    )


async def _order_for_existing_request(conn, ingress_key: str, request_hash: str):
    existing = await _get_request_record_with_conn(conn, ingress_key)
    if not existing:
        raise RuntimeError(f"missing idempotency record for {ingress_key}")
    if existing["request_hash"] != request_hash:
        raise IdempotencyConflictError("Idempotency-Key was already used for a different order payload")
    order = await _get_order_with_conn(conn, existing["order_id"])
    if not order:
        raise RuntimeError(f"idempotency record {ingress_key} points to missing order {existing['order_id']}")
    return order


async def create_order_submission(
    ingress_key: str,
    request_hash: str,
    order_id: str,
    customer_id: str,
    restaurant_id: str,
    items: list[dict],
    total_cents: int,
):
    async with pool.connection() as conn:
        async with conn.transaction():
            existing = await _get_request_record_with_conn(conn, ingress_key)
            if existing:
                return await _order_for_existing_request(conn, ingress_key, request_hash), False

            cur = await conn.execute(
                """
                INSERT INTO orders (id, customer_id, restaurant_id, items, total_cents, status)
                VALUES (%s, %s, %s, %s, %s, 'PLACED')
                ON CONFLICT (id) DO NOTHING
                RETURNING *
                """,
                (order_id, customer_id, restaurant_id, Json(items), total_cents),
            )
            order = await cur.fetchone()
            created = order is not None

            if not order:
                order = await _get_order_with_conn(conn, order_id)
                if not _order_payload_matches_row(order, customer_id, restaurant_id, items, total_cents):
                    raise IdempotencyConflictError("order id already exists with a different payload")

            cur = await conn.execute(
                """
                INSERT INTO order_requests (idempotency_key, request_hash, order_id)
                VALUES (%s, %s, %s)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING order_id
                """,
                (ingress_key, request_hash, order_id),
            )
            request_row = await cur.fetchone()
            if not request_row:
                return await _order_for_existing_request(conn, ingress_key, request_hash), False

            if created:
                await conn.execute(
                    "INSERT INTO order_events (order_id, from_status, to_status, detail) "
                    "VALUES (%s, NULL, 'PLACED', 'order created')",
                    (order_id,),
                )
                await queue_outbox_message(
                    conn,
                    ORDERS_TOPIC,
                    order_id,
                    {"order_id": order_id, "thread_id": order_id},
                )
                await queue_outbox_message(
                    conn,
                    EVENTS_TOPIC,
                    order_id,
                    {"orderId": order_id, "fromStatus": None, "toStatus": "PLACED", "detail": "order created"},
                )

            return order, created


async def get_order(order_id):
    async with pool.connection() as conn:
        return await _get_order_with_conn(conn, order_id)


async def get_order_events(order_id, limit=50):
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT * FROM order_events WHERE order_id = %s ORDER BY id DESC LIMIT %s", (order_id, limit)
        )
        return await cur.fetchall()


async def get_latest_failure_diagnosis(order_id):
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            SELECT *
            FROM order_failure_diagnoses
            WHERE order_id = %s
            ORDER BY id DESC
            LIMIT 1
            """,
            (order_id,),
        )
        return await cur.fetchone()


async def list_orders(status=None, limit=50):
    async with pool.connection() as conn:
        if status:
            cur = await conn.execute(
                "SELECT * FROM orders WHERE status = %s ORDER BY created_at DESC LIMIT %s", (status, limit)
            )
        else:
            cur = await conn.execute("SELECT * FROM orders ORDER BY created_at DESC LIMIT %s", (limit,))
        return await cur.fetchall()


async def recent_events(limit=40):
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            SELECT e.*, o.status AS order_status, o.customer_id, o.restaurant_id,
                   d.diagnosis AS ai_diagnosis, d.model AS ai_model,
                   d.created_at AS ai_diagnosed_at
            FROM order_events e
            JOIN orders o ON o.id = e.order_id
            LEFT JOIN LATERAL (
                SELECT diagnosis, model, created_at
                FROM order_failure_diagnoses
                WHERE order_id = o.id
                ORDER BY id DESC
                LIMIT 1
            ) d ON TRUE
            ORDER BY e.id DESC LIMIT %s
            """,
            (limit,),
        )
        return await cur.fetchall()


async def status_counts():
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT status, COUNT(*)::int AS count FROM orders GROUP BY status")
        rows = await cur.fetchall()
        return {row["status"]: row["count"] for row in rows}


async def throughput_last_minutes(minutes=15):
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            SELECT date_trunc('minute', created_at) AS bucket,
                   COUNT(*) FILTER (WHERE to_status = 'PLACED')::int AS placed,
                   COUNT(*) FILTER (WHERE to_status = 'DELIVERED')::int AS delivered,
                   COUNT(*) FILTER (WHERE to_status = 'FAILED')::int AS failed,
                   COUNT(*) FILTER (WHERE to_status = 'CANCELLED')::int AS cancelled
            FROM order_events
            WHERE created_at > now() - (%s || ' minutes')::interval
              AND to_status IN ('PLACED', 'DELIVERED', 'FAILED', 'CANCELLED')
            GROUP BY bucket
            ORDER BY bucket ASC
            """,
            (minutes,),
        )
        return await cur.fetchall()


async def request_cancel(order_id):
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            UPDATE orders SET cancel_requested = TRUE, version = version + 1, updated_at = now()
            WHERE id = %s AND status = ANY(%s)
            RETURNING *
            """,
            (order_id, CANCELLABLE_STAGES),
        )
        return await cur.fetchone()


async def retry_order(order_id, thread_id: str):
    async with pool.connection() as conn:
        async with conn.transaction():
            cur = await conn.execute(
                """
                UPDATE orders SET status = 'PLACED', attempt_count = 0, last_error = NULL,
                       cancel_requested = FALSE, version = version + 1, updated_at = now()
                WHERE id = %s AND status = 'FAILED'
                RETURNING *
                """,
                (order_id,),
            )
            row = await cur.fetchone()
            if not row:
                return None

            await conn.execute(
                "INSERT INTO order_events (order_id, from_status, to_status, detail) "
                "VALUES (%s, 'FAILED', 'PLACED', 'manual retry from ops dashboard')",
                (order_id,),
            )
            await queue_outbox_message(
                conn,
                ORDERS_TOPIC,
                str(order_id),
                {"order_id": str(order_id), "thread_id": thread_id},
            )
            await queue_outbox_message(
                conn,
                EVENTS_TOPIC,
                str(order_id),
                {
                    "orderId": str(order_id),
                    "fromStatus": "FAILED",
                    "toStatus": "PLACED",
                    "detail": "manual retry from ops dashboard",
                },
            )
            return row


async def avg_fulfillment_seconds():
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            SELECT AVG(EXTRACT(EPOCH FROM (updated_at - created_at)))::float AS avg_seconds
            FROM orders WHERE status = 'DELIVERED' AND updated_at > now() - interval '30 minutes'
            """
        )
        row = await cur.fetchone()
        return row["avg_seconds"] if row else None


async def publish_outbox_batch(send_message, limit: int = 100) -> dict:
    return await publish_outbox_batch_shared(pool, send_message, limit)
