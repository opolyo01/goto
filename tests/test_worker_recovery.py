import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from services.worker.app.main import run_order


class WorkerRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_run_order_resumes_existing_checkpoint(self):
        order = {
            "customer_id": "customer-1",
            "restaurant_id": "restaurant-1",
            "courier_id": None,
            "status": "READY",
            "attempt_count": 0,
            "last_error": None,
        }
        compiled_graph = SimpleNamespace(
            aget_state=AsyncMock(return_value=SimpleNamespace(values={"status": "READY"})),
            ainvoke=AsyncMock(),
        )

        with patch("services.worker.app.main.db.get_order", new=AsyncMock(return_value=order)), patch(
            "services.worker.app.main.db.mark_failed",
            new=AsyncMock(),
        ) as mark_failed:
            await run_order(compiled_graph, "order-1", "thread-1")

        compiled_graph.ainvoke.assert_awaited_once_with(None, config={"configurable": {"thread_id": "thread-1"}})
        mark_failed.assert_not_awaited()
