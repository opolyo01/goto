import unittest
from unittest.mock import AsyncMock, patch

import httpx

from services.worker.app import graph


class WorkerFailureTests(unittest.IsolatedAsyncioTestCase):
    async def test_confirm_node_records_attempt_failure_and_reraises(self):
        state = {
            "order_id": "order-1",
            "restaurant_id": "restaurant-1",
            "status": "PLACED",
        }

        with patch.object(
            graph.downstream,
            "restaurant_confirm",
            new=AsyncMock(side_effect=httpx.ConnectTimeout("restaurant unavailable")),
        ), patch.object(graph.effects, "record_attempt_failure", new=AsyncMock()) as record_failure, patch.object(
            graph.effects,
            "advance",
            new=AsyncMock(),
        ) as advance:
            with self.assertRaises(httpx.ConnectTimeout):
                await graph.confirm_node(state)

        record_failure.assert_awaited_once()
        advance.assert_not_awaited()
