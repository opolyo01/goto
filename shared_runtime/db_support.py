from psycopg.types.json import Json

SCHEMA_MIGRATION_LOCK_ID = 407589210045389221

RUNTIME_MIGRATIONS = [
    """
    CREATE TABLE IF NOT EXISTS order_requests (
        idempotency_key TEXT PRIMARY KEY,
        request_hash    TEXT NOT NULL,
        order_id        UUID NOT NULL REFERENCES orders (id),
        created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS outbox_messages (
        id               BIGSERIAL PRIMARY KEY,
        topic            TEXT NOT NULL,
        message_key      TEXT NOT NULL,
        payload          JSONB NOT NULL,
        publish_attempts INTEGER NOT NULL DEFAULT 0,
        published_at     TIMESTAMPTZ,
        last_attempt_at  TIMESTAMPTZ,
        last_error       TEXT,
        created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_outbox_messages_unpublished ON outbox_messages (published_at, id) WHERE published_at IS NULL",
    "ALTER TABLE orders ADD COLUMN IF NOT EXISTS version INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE orders ADD COLUMN IF NOT EXISTS attempt_count INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE orders ADD COLUMN IF NOT EXISTS cancel_requested BOOLEAN NOT NULL DEFAULT FALSE",
    "ALTER TABLE orders ADD COLUMN IF NOT EXISTS last_error TEXT",
    "ALTER TABLE order_events ADD COLUMN IF NOT EXISTS worker_id TEXT",
    """
    CREATE TABLE IF NOT EXISTS order_failure_diagnoses (
        id             BIGSERIAL PRIMARY KEY,
        order_id       UUID NOT NULL REFERENCES orders (id),
        order_version  INTEGER NOT NULL,
        model           TEXT NOT NULL,
        prompt_version  TEXT NOT NULL,
        diagnosis       JSONB NOT NULL,
        created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
        UNIQUE (order_id, order_version)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_order_failure_diagnoses_order_id ON order_failure_diagnoses (order_id, created_at DESC)",
]


async def ensure_runtime_schema(pool):
    async with pool.connection() as conn:
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(%s)", (SCHEMA_MIGRATION_LOCK_ID,))
            for statement in RUNTIME_MIGRATIONS:
                await conn.execute(statement)


async def queue_outbox_message(conn, topic: str, message_key: str, payload: dict):
    await conn.execute(
        "INSERT INTO outbox_messages (topic, message_key, payload) VALUES (%s, %s, %s)",
        (topic, message_key, Json(payload)),
    )


async def publish_outbox_batch(pool, send_message, limit: int = 100) -> dict:
    processed = 0
    published = 0
    failed = 0
    last_error: str | None = None

    async with pool.connection() as conn:
        async with conn.transaction():
            cur = await conn.execute(
                """
                SELECT *
                FROM outbox_messages
                WHERE published_at IS NULL
                ORDER BY id
                LIMIT %s
                FOR UPDATE SKIP LOCKED
                """,
                (limit,),
            )
            batch = await cur.fetchall()

            for message in batch:
                processed += 1
                try:
                    await send_message(message["topic"], message["message_key"], message["payload"])
                except Exception as exc:
                    failed += 1
                    last_error = str(exc)
                    await conn.execute(
                        """
                        UPDATE outbox_messages
                        SET publish_attempts = publish_attempts + 1,
                            last_attempt_at = now(),
                            last_error = %s
                        WHERE id = %s
                        """,
                        (str(exc)[:500], message["id"]),
                    )
                else:
                    published += 1
                    await conn.execute(
                        """
                        UPDATE outbox_messages
                        SET publish_attempts = publish_attempts + 1,
                            last_attempt_at = now(),
                            published_at = now(),
                            last_error = NULL
                        WHERE id = %s
                        """,
                        (message["id"],),
                    )

    return {"processed": processed, "published": published, "failed": failed, "last_error": last_error}
