import os

from psycopg.rows import dict_row
from psycopg.types.json import Json
from psycopg_pool import AsyncConnectionPool

from shared_runtime.db_support import ensure_runtime_schema, publish_outbox_batch as publish_outbox_batch_shared
from shared_runtime.db_support import queue_outbox_message

from .constants import EVENTS_TOPIC

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/orders")

pool = AsyncConnectionPool(
    DATABASE_URL, min_size=2, max_size=25, kwargs={"row_factory": dict_row, "autocommit": True}, open=False
)


async def init_pool():
    await pool.open(wait=True)
    await ensure_schema()


async def ensure_schema():
    await ensure_runtime_schema(pool)


async def close_pool():
    await pool.close()


async def get_order(order_id: str):
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT * FROM orders WHERE id = %s", (order_id,))
        return await cur.fetchone()


async def is_cancel_requested(order_id: str) -> bool:
    order = await get_order(order_id)
    return bool(order and order["cancel_requested"])


async def persist_transition(order_id, from_status, to_status, detail, worker_id, extra_fields=None):
    """Optimistic compare-and-swap: only applies if the row is still at
    `from_status`. Returns None (a safe no-op) if some other delivery of
    this order's work already advanced it past that point -- expected and
    harmless under at-least-once processing."""

    extra_fields = extra_fields or {}
    set_clauses = ["status = %s", "last_error = NULL", "version = version + 1", "updated_at = now()"]
    params = [to_status]
    for key, value in extra_fields.items():
        set_clauses.append(f"{key} = %s")
        params.append(value)
    params += [order_id, from_status]

    sql = f"UPDATE orders SET {', '.join(set_clauses)} WHERE id = %s AND status = %s RETURNING *"

    async with pool.connection() as conn:
        async with conn.transaction():
            cur = await conn.execute(sql, params)
            row = await cur.fetchone()
            if row:
                await conn.execute(
                    "INSERT INTO order_events (order_id, from_status, to_status, detail, worker_id) "
                    "VALUES (%s, %s, %s, %s, %s)",
                    (order_id, from_status, to_status, detail, worker_id),
                )
                await queue_outbox_message(
                    conn,
                    EVENTS_TOPIC,
                    order_id,
                    {"orderId": order_id, "fromStatus": from_status, "toStatus": to_status, "detail": detail},
                )
            return row


async def persist_attempt_failure(order_id: str, status: str, error_message: str, worker_id: str):
    detail = f"attempt failed: {error_message}"[:500]
    async with pool.connection() as conn:
        async with conn.transaction():
            await conn.execute(
                "UPDATE orders SET attempt_count = attempt_count + 1, last_error = %s, updated_at = now() WHERE id = %s",
                (error_message[:300], order_id),
            )
            await conn.execute(
                "INSERT INTO order_events (order_id, from_status, to_status, detail, worker_id) "
                "VALUES (%s, %s, %s, %s, %s)",
                (order_id, status, status, detail, worker_id),
            )
            await queue_outbox_message(
                conn,
                EVENTS_TOPIC,
                order_id,
                {"orderId": order_id, "fromStatus": status, "toStatus": status, "detail": detail},
            )


async def mark_failed(order_id: str, error_message: str, worker_id: str):
    async with pool.connection() as conn:
        async with conn.transaction():
            prior_cur = await conn.execute("SELECT status FROM orders WHERE id = %s", (order_id,))
            prior = await prior_cur.fetchone()
            from_status = prior["status"] if prior else None

            cur = await conn.execute(
                "UPDATE orders SET status = 'FAILED', last_error = %s, version = version + 1, updated_at = now() "
                "WHERE id = %s AND status NOT IN ('DELIVERED', 'CANCELLED', 'FAILED') RETURNING *",
                (error_message[:300], order_id),
            )
            row = await cur.fetchone()
            if row:
                detail = error_message[:500]
                await conn.execute(
                    "INSERT INTO order_events (order_id, from_status, to_status, detail, worker_id) "
                    "VALUES (%s, %s, 'FAILED', %s, %s)",
                    (order_id, from_status, detail, worker_id),
                )
                await queue_outbox_message(
                    conn,
                    EVENTS_TOPIC,
                    order_id,
                    {"orderId": order_id, "fromStatus": from_status, "toStatus": "FAILED", "detail": detail},
                )
            return row


async def get_failure_context(order_id: str, event_limit: int = 12) -> dict | None:
    """Return a data-minimized, chronological context for AI interpretation."""

    async with pool.connection() as conn:
        order_cur = await conn.execute(
            "SELECT id, status, attempt_count, last_error, version, created_at, updated_at "
            "FROM orders WHERE id = %s",
            (order_id,),
        )
        order = await order_cur.fetchone()
        if not order:
            return None

        events_cur = await conn.execute(
            """
            SELECT from_status, to_status, detail, created_at
            FROM (
                SELECT from_status, to_status, detail, created_at, id
                FROM order_events
                WHERE order_id = %s
                ORDER BY id DESC
                LIMIT %s
            ) recent
            ORDER BY id ASC
            """,
            (order_id, event_limit),
        )
        events = await events_cur.fetchall()
        return {"order": order, "recent_events": events}


async def persist_failure_diagnosis(
    order_id: str,
    order_version: int,
    model: str,
    prompt_version: str,
    diagnosis: dict,
):
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            INSERT INTO order_failure_diagnoses
                (order_id, order_version, model, prompt_version, diagnosis)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (order_id, order_version) DO NOTHING
            RETURNING *
            """,
            (order_id, order_version, model, prompt_version, Json(diagnosis)),
        )
        return await cur.fetchone()


async def publish_outbox_batch(send_message, limit: int = 100) -> dict:
    return await publish_outbox_batch_shared(pool, send_message, limit)
