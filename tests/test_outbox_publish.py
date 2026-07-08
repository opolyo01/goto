import asyncio
import unittest
from unittest.mock import AsyncMock

from shared_runtime.runtime_support import ServiceRuntimeState, run_outbox_publisher_forever


class OutboxPublishTests(unittest.IsolatedAsyncioTestCase):
    async def test_outbox_publisher_records_failures_without_crashing(self):
        runtime = ServiceRuntimeState()
        publish_batch = AsyncMock(
            side_effect=[
                {"processed": 1, "published": 0, "failed": 1, "last_error": "broker unavailable"},
                asyncio.CancelledError(),
            ]
        )

        with self.assertRaises(asyncio.CancelledError):
            await run_outbox_publisher_forever(runtime, publish_batch, "outbox publish error")

        self.assertEqual(runtime.last_outbox_error, "broker unavailable")
