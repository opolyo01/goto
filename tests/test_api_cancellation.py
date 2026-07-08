import unittest
from unittest.mock import AsyncMock, patch

from fastapi import HTTPException

from services.api.app.constants import CANCELLABLE_STAGES, OUT_FOR_DELIVERY
from services.api.app.main import cancel_order_endpoint


class CancellationContractTests(unittest.IsolatedAsyncioTestCase):
    def test_out_for_delivery_is_not_cancellable(self):
        self.assertNotIn(OUT_FOR_DELIVERY, CANCELLABLE_STAGES)

    async def test_cancel_endpoint_rejects_non_cancellable_orders(self):
        with patch("services.api.app.main.db.request_cancel", new=AsyncMock(return_value=None)):
            with self.assertRaises(HTTPException) as ctx:
                await cancel_order_endpoint("order-1")

        self.assertEqual(ctx.exception.status_code, 409)
