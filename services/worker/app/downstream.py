import os

import httpx

RESTAURANT_URL = os.environ.get("RESTAURANT_SIM_URL", "http://restaurant-sim:4001")
COURIER_URL = os.environ.get("COURIER_SIM_URL", "http://courier-sim:4002")
CALL_TIMEOUT_SECONDS = float(os.environ.get("DOWNSTREAM_TIMEOUT_SECONDS", "4.0"))

_client: httpx.AsyncClient | None = None


def _get_client() -> httpx.AsyncClient:
    global _client
    if _client is None:
        _client = httpx.AsyncClient(timeout=CALL_TIMEOUT_SECONDS)
    return _client


async def _call(base_url: str, path: str, idempotency_key: str, body: dict | None = None) -> dict:
    client = _get_client()
    resp = await client.post(f"{base_url}{path}", json=body or {}, headers={"Idempotency-Key": idempotency_key})
    # raise_for_status() raises httpx.HTTPStatusError, which LangGraph's
    # default RetryPolicy specifically recognizes and retries on 5xx (a
    # plain RuntimeError would NOT be retried -- LangGraph treats bare
    # exceptions as programming bugs, not transient failures).
    resp.raise_for_status()
    return resp.json()


async def restaurant_confirm(order_id: str, restaurant_id: str, idempotency_key: str) -> dict:
    return await _call(RESTAURANT_URL, f"/orders/{order_id}/confirm", idempotency_key, {"restaurantId": restaurant_id})


async def restaurant_prepare(order_id: str, restaurant_id: str, idempotency_key: str) -> dict:
    return await _call(RESTAURANT_URL, f"/orders/{order_id}/prepare", idempotency_key, {"restaurantId": restaurant_id})


async def restaurant_ready(order_id: str, restaurant_id: str, idempotency_key: str) -> dict:
    return await _call(RESTAURANT_URL, f"/orders/{order_id}/ready", idempotency_key, {"restaurantId": restaurant_id})


async def courier_assign(order_id: str, idempotency_key: str) -> dict:
    return await _call(COURIER_URL, f"/orders/{order_id}/assign", idempotency_key, {})


async def courier_deliver(order_id: str, courier_id: str | None, idempotency_key: str) -> dict:
    return await _call(COURIER_URL, f"/orders/{order_id}/deliver", idempotency_key, {"courierId": courier_id})
