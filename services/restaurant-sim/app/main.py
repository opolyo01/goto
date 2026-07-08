import asyncio
import os
import random
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI, Header, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from . import chaos

BASE_FAILURE_RATE = float(os.environ.get("FAILURE_RATE", "0.08"))


async def sweep_loop():
    while True:
        await asyncio.sleep(30)
        chaos.sweep_idempotency_cache()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    task = asyncio.create_task(sweep_loop())
    yield
    task.cancel()


app = FastAPI(title="restaurant-sim", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


async def handle_stage(order_id: str, path: str, idempotency_key: str, min_ms: float, max_ms: float, failure_rate: float, stage: str):
    cached = chaos.check_idempotency(idempotency_key)
    if cached:
        return JSONResponse(cached, headers={"X-Idempotent-Replay": "true"})

    if chaos.is_in_outage():
        await chaos.sleep_for(chaos.random_latency(150, 500))
        chaos.record_request(False)
        return JSONResponse({"error": "restaurant-sim: service unavailable (chaos outage)"}, status_code=503)

    latency = chaos.random_latency(min_ms, max_ms)
    await chaos.sleep_for(latency)
    chaos.record_latency(latency)

    if random.random() < chaos.current_failure_rate(failure_rate):
        chaos.record_request(False)
        return JSONResponse({"error": "restaurant-sim: simulated downstream failure"}, status_code=500)

    chaos.record_request(True)
    result = {"ok": True, "orderId": order_id, "stage": stage, "at": datetime.now(timezone.utc).isoformat()}
    chaos.store_idempotency(idempotency_key, result)
    return JSONResponse(result)


@app.post("/orders/{order_id}/confirm")
async def confirm(order_id: str, request: Request, idempotency_key: str | None = Header(default=None, alias="Idempotency-Key")):
    key = idempotency_key or f"{order_id}:confirm"
    return await handle_stage(order_id, "/confirm", key, 150, 900, BASE_FAILURE_RATE, "confirmed")


@app.post("/orders/{order_id}/prepare")
async def prepare(order_id: str, request: Request, idempotency_key: str | None = Header(default=None, alias="Idempotency-Key")):
    key = idempotency_key or f"{order_id}:prepare"
    return await handle_stage(order_id, "/prepare", key, 600, 2500, BASE_FAILURE_RATE + 0.02, "preparing")


@app.post("/orders/{order_id}/ready")
async def ready(order_id: str, request: Request, idempotency_key: str | None = Header(default=None, alias="Idempotency-Key")):
    key = idempotency_key or f"{order_id}:ready"
    return await handle_stage(order_id, "/ready", key, 150, 700, max(BASE_FAILURE_RATE - 0.03, 0.01), "ready")


@app.get("/health")
async def health():
    outage = chaos.is_in_outage()
    return JSONResponse(
        {"status": "degraded" if outage else "ok", "service": "restaurant-sim", **chaos.status_snapshot()},
        status_code=503 if outage else 200,
    )


@app.get("/metrics")
async def metrics():
    return {"service": "restaurant-sim", **chaos.stats()}


@app.post("/chaos/outage")
async def chaos_outage(body: dict):
    return chaos.set_outage(bool(body.get("enabled")), body.get("durationMs"))


@app.post("/chaos/failure-rate")
async def chaos_failure_rate(body: dict):
    chaos.set_failure_rate(body.get("rate"))
    return {"failureRateOverride": body.get("rate")}
