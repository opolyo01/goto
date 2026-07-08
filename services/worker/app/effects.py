"""Glue between a graph node's outcome and the two places the outside world
learns about it: the Postgres business tables (source of truth, queried by
the dashboard) and the outbox rows that eventually land on the
`pipeline.events` Kafka topic."""

from . import db


async def advance(order_id, from_status, to_status, detail, worker_id, extra_fields=None):
    return await db.persist_transition(order_id, from_status, to_status, detail, worker_id, extra_fields)


async def record_attempt_failure(order_id, status, error_message, worker_id):
    await db.persist_attempt_failure(order_id, status, error_message, worker_id)
