import os

from psycopg.rows import dict_row
from psycopg.types.json import Json
from psycopg_pool import AsyncConnectionPool

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/orders")

pool = AsyncConnectionPool(
    DATABASE_URL, min_size=2, max_size=10, kwargs={"row_factory": dict_row, "autocommit": True}, open=False
)


async def init_pool():
    await pool.open(wait=True)


async def close_pool():
    await pool.close()


async def create_order(order_id, customer_id, restaurant_id, items, total_cents):
    async with pool.connection() as conn:
        cur = await conn.execute(
            """
            INSERT INTO orders (id, customer_id, restaurant_id, items, total_cents, status)
            VALUES (%s, %s, %s, %s, %s, 'PLACED')
            ON CONFLICT (id) DO NOTHING
            RETURNING *
            """,
            (order_id, customer_id, restaurant_id, Json(items), total_cents),
        )
        row = await cur.fetchone()
        if row:
            await conn.execute(
                "INSERT INTO order_events (order_id, from_status, to_status, detail) "
                "VALUES (%s, NULL, 'PLACED', 'order created')",
                (order_id,),
            )
            return row, True
    existing = await get_order(order_id)
    return existing, False


async def get_order(order_id):
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT * FROM orders WHERE id = %s", (order_id,))
        return await cur.fetchone()


async def get_order_events(order_id, limit=50):
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT * FROM order_events WHERE order_id = %s ORDER BY id DESC LIMIT %s", (order_id, limit)
        )
        return await cur.fetchall()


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
            SELECT e.*, o.status AS order_status, o.customer_id, o.restaurant_id
            FROM order_events e JOIN orders o ON o.id = e.order_id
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
            WHERE id = %s AND status NOT IN ('DELIVERED', 'CANCELLED', 'FAILED')
            RETURNING *
            """,
            (order_id,),
        )
        return await cur.fetchone()


async def retry_order(order_id):
    async with pool.connection() as conn:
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
        if row:
            await conn.execute(
                "INSERT INTO order_events (order_id, from_status, to_status, detail) "
                "VALUES (%s, 'FAILED', 'PLACED', 'manual retry from ops dashboard')",
                (order_id,),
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
