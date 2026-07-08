"""Glue between a graph node's outcome and the two places the outside world
learns about it: the Postgres business tables (source of truth, queried by
the dashboard) and the `pipeline.events` Kafka topic (live feed)."""

from . import db
from .kafka_io import publish_event


async def advance(order_id, from_status, to_status, detail, worker_id, extra_fields=None):
    row = await db.persist_transition(order_id, from_status, to_status, detail, worker_id, extra_fields)
    if row:
        await publish_event(order_id, from_status, to_status, detail)
    return row


async def record_attempt_failure(order_id, status, error_message, worker_id):
    await db.persist_attempt_failure(order_id, status, error_message, worker_id)
    await publish_event(order_id, status, status, f"attempt failed: {error_message}")
