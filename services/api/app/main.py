import asyncio
import json
import time
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import partial

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from shared_runtime.runtime_support import ServiceRuntimeState, run_outbox_publisher_forever, seconds_since

from . import db, kafka_admin
from .constants import ACTIVE_STAGES, ALL_STAGES
from .kafka_io import (
    broadcaster,
    close_producer,
    consume_events_forever,
    init_producer,
    producer_is_ready,
    send_message,
)
from .models import CreateOrderRequest
from .order_ingress import (
    IdempotencyConflictError,
    MissingIngressIdentityError,
    fingerprint_order_payload,
    resolve_ingress_key,
    resolved_order_id,
)

@dataclass
class RuntimeState(ServiceRuntimeState):
    last_snapshot_ok_at: float | None = None


runtime = RuntimeState()


async def build_snapshot():
    counts, queue_status, avg_seconds, throughput = await asyncio.gather(
        db.status_counts(),
        kafka_admin.worker_pool_status(),
        db.avg_fulfillment_seconds(),
        db.throughput_last_minutes(15),
    )

    stage_counts = {stage: counts.get(stage, 0) for stage in ALL_STAGES}
    total_orders = sum(counts.values())
    in_flight = sum(counts.get(stage, 0) for stage in ACTIVE_STAGES)

    return {
        "at": datetime.now(timezone.utc).isoformat(),
        "stageCounts": stage_counts,
        "totalOrders": total_orders,
        "inFlight": in_flight,
        "delivered": counts.get("DELIVERED", 0),
        "failed": counts.get("FAILED", 0),
        "cancelled": counts.get("CANCELLED", 0),
        "avgFulfillmentSeconds": avg_seconds,
        "queue": queue_status,
        "throughput": throughput,
    }


async def periodic_snapshot_broadcaster():
    while True:
        await asyncio.sleep(1)
        try:
            snapshot = await build_snapshot()
            await broadcaster.publish("stats", snapshot)
            runtime.last_snapshot_ok_at = time.monotonic()
        except Exception as exc:  # keep the loop alive across transient DB/Kafka hiccups
            print(f"snapshot error: {exc}")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await db.init_pool()
    await init_producer()
    runtime.producer_ready = producer_is_ready()
    publish_batch = partial(db.publish_outbox_batch, send_message, 100)
    tasks = {
        "events_consumer": asyncio.create_task(consume_events_forever()),
        "snapshot_broadcaster": asyncio.create_task(periodic_snapshot_broadcaster()),
        "outbox_publisher": asyncio.create_task(
            run_outbox_publisher_forever(runtime, publish_batch, "outbox publish error")
        ),
    }
    for name, task in tasks.items():
        runtime.register(name, task)
    yield
    for task in tasks.values():
        task.cancel()
    await close_producer()
    await db.close_pool()


app = FastAPI(title="Order Pipeline API", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


@app.post("/orders", status_code=201)
async def create_order_endpoint(body: CreateOrderRequest, idempotency_key: str | None = Header(default=None, alias="Idempotency-Key")):
    try:
        ingress_key = resolve_ingress_key(idempotency_key, body.id)
    except MissingIngressIdentityError as exc:
        raise HTTPException(400, str(exc))

    order_id = resolved_order_id(body.id, ingress_key)
    request_hash = fingerprint_order_payload(body)
    total_cents = sum(item.qty * item.priceCents for item in body.items)
    items = [item.model_dump(mode="json") for item in body.items]

    try:
        order, created = await db.create_order_submission(
            ingress_key=ingress_key,
            request_hash=request_hash,
            order_id=order_id,
            customer_id=body.customerId,
            restaurant_id=body.restaurantId,
            items=items,
            total_cents=total_cents,
        )
    except IdempotencyConflictError as exc:
        raise HTTPException(409, str(exc))

    return {"order": order, "deduplicated": not created}


@app.get("/orders")
async def list_orders_endpoint(status: str | None = None, limit: int = 50):
    rows = await db.list_orders(status=status, limit=min(limit, 200))
    return {"orders": rows}


@app.get("/orders/{order_id}")
async def get_order_endpoint(order_id: str):
    order = await db.get_order(order_id)
    if not order:
        raise HTTPException(404, "not found")
    events, diagnosis = await asyncio.gather(
        db.get_order_events(order_id),
        db.get_latest_failure_diagnosis(order_id),
    )
    return {"order": order, "events": events, "aiDiagnosis": diagnosis}


@app.post("/orders/{order_id}/cancel")
async def cancel_order_endpoint(order_id: str):
    order = await db.request_cancel(order_id)
    if not order:
        raise HTTPException(409, "order not found or no longer in a cancellable stage")
    return {"order": order}


@app.post("/orders/{order_id}/retry")
async def retry_order_endpoint(order_id: str):
    thread_id = f"{order_id}:retry-{uuid.uuid4().hex[:8]}"
    order = await db.retry_order(order_id, thread_id)
    if not order:
        raise HTTPException(409, "order not found or not in FAILED state")
    return {"order": order, "threadId": thread_id}


@app.get("/metrics")
async def metrics_endpoint():
    return await build_snapshot()


@app.get("/activity")
async def activity_endpoint(limit: int = 40):
    return {"events": await db.recent_events(min(limit, 200))}


def sse_format(event: str, data) -> str:
    return f"event: {event}\ndata: {json.dumps(data, default=str)}\n\n"


async def event_stream(request: Request):
    q = broadcaster.subscribe()
    try:
        yield sse_format("stats", await build_snapshot())
        while True:
            if await request.is_disconnected():
                break
            try:
                event_type, data = await asyncio.wait_for(q.get(), timeout=15)
                yield sse_format(event_type, data)
            except asyncio.TimeoutError:
                yield ": keep-alive\n\n"
    finally:
        broadcaster.unsubscribe(q)


@app.get("/stream")
async def stream_endpoint(request: Request):
    return StreamingResponse(
        event_stream(request),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "Connection": "keep-alive", "X-Accel-Buffering": "no"},
    )


@app.get("/health")
async def health_endpoint():
    task_status = runtime.task_status()
    snapshot_fresh = runtime.last_snapshot_ok_at is not None and seconds_since(runtime.last_snapshot_ok_at) <= 10
    outbox_alive = runtime.last_outbox_sweep_at is not None and seconds_since(runtime.last_outbox_sweep_at) <= 10
    kafka_ready = producer_is_ready() and all(task_status.values())
    db_ok = True
    db_error: str | None = None

    try:
        async with db.pool.connection() as conn:
            await conn.execute("SELECT 1")
    except Exception as exc:
        db_ok = False
        db_error = str(exc)

    payload = {
        "status": "ok" if db_ok and kafka_ready and snapshot_fresh and outbox_alive else "degraded",
        "service": "api",
        "sseClients": len(broadcaster._subscribers),
        "dbReady": db_ok,
        "dbError": db_error,
        "kafkaReady": kafka_ready,
        "snapshotFresh": snapshot_fresh,
        "outboxHealthy": outbox_alive and runtime.last_outbox_error is None,
        "lastSnapshotSecondsAgo": seconds_since(runtime.last_snapshot_ok_at),
        "lastOutboxPublishSecondsAgo": seconds_since(runtime.last_outbox_publish_at),
        "lastOutboxError": runtime.last_outbox_error,
        "tasks": task_status,
    }
    if payload["status"] != "ok":
        return JSONResponse(payload, status_code=503)
    return payload
