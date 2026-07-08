import json
import unittest
from unittest.mock import patch

from services.api.app.main import health_endpoint


class ApiHealthTests(unittest.IsolatedAsyncioTestCase):
    async def test_health_endpoint_returns_structured_503_on_db_failure(self):
        with patch("services.api.app.main.db.pool.connection", side_effect=RuntimeError("db unavailable")):
            response = await health_endpoint()

        self.assertEqual(response.status_code, 503)
        payload = json.loads(response.body)
        self.assertFalse(payload["dbReady"])
        self.assertEqual(payload["dbError"], "db unavailable")
        self.assertEqual(payload["status"], "degraded")
