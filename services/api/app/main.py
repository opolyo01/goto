import asyncio
import json
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse

from . import db, kafka_admin
from .constants import ACTIVE_STAGES, ALL_STAGES
from .kafka_io import broadcaster, close_producer, consume_events_forever, enqueue_order_job, init_producer
from .models import CreateOrderRequest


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
        except Exception as exc:  # keep the loop alive across transient DB/Kafka hiccups
            print(f"snapshot error: {exc}")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await db.init_pool()
    await init_producer()
    tasks = [
        asyncio.create_task(consume_events_forever()),
        asyncio.create_task(periodic_snapshot_broadcaster()),
    ]
    yield
    for t in tasks:
        t.cancel()
    await close_producer()
    await db.close_pool()


app = FastAPI(title="Order Pipeline API", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


@app.post("/orders", status_code=201)
async def create_order_endpoint(body: CreateOrderRequest):
    order_id = body.resolved_id()
    total_cents = sum(item.qty * item.priceCents for item in body.items)
    items = [item.model_dump() for item in body.items]

    order, created = await db.create_order(order_id, body.customerId, body.restaurantId, items, total_cents)

    if created:
        await enqueue_order_job(order_id)
        await broadcaster.publish(
            "order-event",
            {"orderId": order_id, "fromStatus": None, "toStatus": "PLACED", "detail": "order created"},
        )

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
    events = await db.get_order_events(order_id)
    return {"order": order, "events": events}


@app.post("/orders/{order_id}/cancel")
async def cancel_order_endpoint(order_id: str):
    order = await db.request_cancel(order_id)
    if not order:
        raise HTTPException(409, "order not found or already terminal")
    return {"order": order}


@app.post("/orders/{order_id}/retry")
async def retry_order_endpoint(order_id: str):
    order = await db.retry_order(order_id)
    if not order:
        raise HTTPException(409, "order not found or not in FAILED state")
    # A fresh thread_id gives this retry a clean LangGraph checkpoint history
    # instead of resuming into the failed run's saved state.
    import uuid

    thread_id = f"{order_id}:retry-{uuid.uuid4().hex[:8]}"
    await enqueue_order_job(order_id, thread_id=thread_id)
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
    try:
        async with db.pool.connection() as conn:
            await conn.execute("SELECT 1")
        return {"status": "ok", "service": "api", "sseClients": len(broadcaster._subscribers)}
    except Exception as exc:
        raise HTTPException(503, f"degraded: {exc}")
