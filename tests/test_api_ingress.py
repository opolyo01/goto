import unittest
from unittest.mock import AsyncMock, patch

from fastapi import HTTPException

from services.api.app.main import create_order_endpoint
from services.api.app.models import CreateOrderRequest
from services.api.app.order_ingress import resolve_ingress_key, resolved_order_id


class ApiIngressTests(unittest.IsolatedAsyncioTestCase):
    async def test_create_order_requires_stable_ingress_identity(self):
        body = CreateOrderRequest(
            customerId="customer-1",
            restaurantId="restaurant-1",
            items=[{"name": "Pizza", "qty": 1, "priceCents": 1200}],
        )

        with self.assertRaises(HTTPException) as ctx:
            await create_order_endpoint(body, None)

        self.assertEqual(ctx.exception.status_code, 400)
        self.assertIn("Idempotency-Key", str(ctx.exception.detail))

    async def test_create_order_uses_deterministic_ingress_identity(self):
        body = CreateOrderRequest(
            customerId="customer-1",
            restaurantId="restaurant-1",
            items=[{"name": "Pizza", "qty": 1, "priceCents": 1200}],
        )
        ingress_key = resolve_ingress_key("demo-key", None)
        order_id = resolved_order_id(None, ingress_key)

        with patch(
            "services.api.app.main.db.create_order_submission",
            new=AsyncMock(return_value=({"id": order_id, "status": "PLACED"}, False)),
        ) as create_submission:
            response = await create_order_endpoint(body, "demo-key")

        self.assertTrue(response["deduplicated"])
        self.assertEqual(response["order"]["id"], order_id)
        self.assertEqual(create_submission.await_args.kwargs["ingress_key"], ingress_key)
        self.assertEqual(create_submission.await_args.kwargs["order_id"], order_id)
