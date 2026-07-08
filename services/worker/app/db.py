import os

from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/orders")

pool = AsyncConnectionPool(
    DATABASE_URL, min_size=2, max_size=25, kwargs={"row_factory": dict_row, "autocommit": True}, open=False
)


async def init_pool():
    await pool.open(wait=True)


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
    set_clauses = ["status = %s", "attempt_count = attempt_count + 1", "last_error = NULL", "version = version + 1", "updated_at = now()"]
    params = [to_status]
    for key, value in extra_fields.items():
        set_clauses.append(f"{key} = %s")
        params.append(value)
    params += [order_id, from_status]

    sql = f"UPDATE orders SET {', '.join(set_clauses)} WHERE id = %s AND status = %s RETURNING *"

    async with pool.connection() as conn:
        cur = await conn.execute(sql, params)
        row = await cur.fetchone()
        if row:
            await conn.execute(
                "INSERT INTO order_events (order_id, from_status, to_status, detail, worker_id) "
                "VALUES (%s, %s, %s, %s, %s)",
                (order_id, from_status, to_status, detail, worker_id),
            )
        return row


async def persist_attempt_failure(order_id: str, status: str, error_message: str, worker_id: str):
    async with pool.connection() as conn:
        await conn.execute(
            "UPDATE orders SET attempt_count = attempt_count + 1, last_error = %s, updated_at = now() WHERE id = %s",
            (error_message[:300], order_id),
        )
        await conn.execute(
            "INSERT INTO order_events (order_id, from_status, to_status, detail, worker_id) "
            "VALUES (%s, %s, %s, %s, %s)",
            (order_id, status, status, f"attempt failed: {error_message}"[:500], worker_id),
        )


async def mark_failed(order_id: str, error_message: str, worker_id: str):
    async with pool.connection() as conn:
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
            await conn.execute(
                "INSERT INTO order_events (order_id, from_status, to_status, detail, worker_id) "
                "VALUES (%s, %s, 'FAILED', %s, %s)",
                (order_id, from_status, error_message[:500], worker_id),
            )
        return row
