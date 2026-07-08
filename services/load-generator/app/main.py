import asyncio
import os
import random
import time
import uuid
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

API_URL = os.environ.get("API_URL", "http://api:4000")
DEFAULT_RATE = float(os.environ.get("DEFAULT_RATE_PER_SECOND", "2"))

RESTAURANTS = [f"restaurant-{i}" for i in range(1, 9)]
MENU = [
    {"name": "Margherita Pizza", "priceCents": 1399},
    {"name": "Cheeseburger", "priceCents": 999},
    {"name": "Pad Thai", "priceCents": 1299},
    {"name": "Caesar Salad", "priceCents": 899},
    {"name": "Sushi Roll", "priceCents": 1599},
    {"name": "Tacos (3pc)", "priceCents": 1099},
    {"name": "Ramen", "priceCents": 1499},
    {"name": "Fries", "priceCents": 499},
    {"name": "Soda", "priceCents": 299},
]


class LoadState:
    def __init__(self):
        self.rate_per_second = DEFAULT_RATE
        self.burst_multiplier = 1.0
        self.burst_until = 0.0
        self.running = True
        self.total_sent = 0
        self.total_errors = 0

    def burst_active(self) -> bool:
        return time.monotonic() < self.burst_until

    def effective_rate(self) -> float:
        multiplier = self.burst_multiplier if self.burst_active() else 1.0
        return max(self.rate_per_second * multiplier, 0.01)


state = LoadState()


def random_order() -> dict:
    order_id = str(uuid.uuid4())
    items = [dict(random.choice(MENU), qty=random.randint(1, 3)) for _ in range(random.randint(1, 4))]
    return {
        "id": order_id,
        "customerId": f"customer-{random.randint(1, 5000)}",
        "restaurantId": random.choice(RESTAURANTS),
        "items": items,
    }


async def generator_loop():
    async with httpx.AsyncClient(timeout=5.0) as client:
        while True:
            if not state.running:
                await asyncio.sleep(0.5)
                continue
            interval = 1.0 / state.effective_rate()
            start = time.monotonic()
            try:
                order = random_order()
                resp = await client.post(
                    f"{API_URL}/orders",
                    json=order,
                    headers={"Idempotency-Key": order["id"]},
                )
                if resp.status_code >= 400:
                    state.total_errors += 1
                else:
                    state.total_sent += 1
            except Exception:
                state.total_errors += 1
            elapsed = time.monotonic() - start
            await asyncio.sleep(max(interval - elapsed, 0))


@asynccontextmanager
async def lifespan(_app: FastAPI):
    task = asyncio.create_task(generator_loop())
    yield
    task.cancel()


app = FastAPI(title="load-generator", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


@app.get("/health")
async def health():
    return {"status": "ok", "service": "load-generator"}


@app.get("/status")
async def status():
    return {
        "running": state.running,
        "ratePerSecond": state.rate_per_second,
        "burstMultiplier": state.burst_multiplier,
        "burstActive": state.burst_active(),
        "burstRemainingMs": max(round((state.burst_until - time.monotonic()) * 1000), 0),
        "effectiveRatePerSecond": round(state.effective_rate(), 2),
        "totalSent": state.total_sent,
        "totalErrors": state.total_errors,
    }


@app.post("/control")
async def control(ratePerSecond: float | None = None, running: bool | None = None):
    if ratePerSecond is not None:
        state.rate_per_second = max(ratePerSecond, 0)
    if running is not None:
        state.running = running
    return await status()


@app.post("/dinner-rush")
async def dinner_rush(multiplier: float = 8.0, durationMs: float = 30000):
    state.burst_multiplier = max(multiplier, 1.0)
    state.burst_until = time.monotonic() + durationMs / 1000
    return await status()
