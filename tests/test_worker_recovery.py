import unittest
from types import SimpleNamespace
from unittest.mock import ANY, AsyncMock, patch

from services.worker.app import ai_diagnosis
from services.worker.app.main import diagnose_failed_order, run_order


class WorkerRecoveryTests(unittest.IsolatedAsyncioTestCase):
    async def test_failed_order_diagnosis_is_persisted_with_model_metadata(self):
        diagnosis = ai_diagnosis.FailureDiagnosis(
            category="infrastructure",
            summary="Kafka connectivity interrupted order processing.",
            likely_cause="The worker lost access to a required dependency.",
            evidence=["The final error reports a connection failure."],
            recommended_action="Restore dependency health and retry after verification.",
            retry_recommended=True,
            confidence=0.75,
        )
        context = {"order": {"id": "order-1", "status": "FAILED"}, "recent_events": []}

        with patch("services.worker.app.main.ai_diagnosis.is_enabled", return_value=True), patch(
            "services.worker.app.main.db.get_failure_context",
            new=AsyncMock(return_value=context),
        ), patch(
            "services.worker.app.main.ai_diagnosis.diagnose_failure",
            new=AsyncMock(return_value=diagnosis),
        ), patch(
            "services.worker.app.main.db.persist_failure_diagnosis",
            new=AsyncMock(),
        ) as persist:
            await diagnose_failed_order({"id": "order-1", "version": 7})

        persist.assert_awaited_once_with(
            "order-1",
            7,
            ai_diagnosis.MODEL,
            ai_diagnosis.PROMPT_VERSION,
            diagnosis.model_dump(mode="json"),
        )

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

    async def test_run_order_diagnoses_only_after_failed_status_is_persisted(self):
        order = {
            "customer_id": "customer-1",
            "restaurant_id": "restaurant-1",
            "courier_id": None,
            "status": "READY",
            "attempt_count": 0,
            "last_error": None,
        }
        failed_order = {"id": "order-1", "status": "FAILED", "version": 4}
        compiled_graph = SimpleNamespace(
            aget_state=AsyncMock(return_value=SimpleNamespace(values={})),
            ainvoke=AsyncMock(side_effect=RuntimeError("courier unavailable")),
        )

        with patch("services.worker.app.main.db.get_order", new=AsyncMock(return_value=order)), patch(
            "services.worker.app.main.db.mark_failed",
            new=AsyncMock(return_value=failed_order),
        ) as mark_failed, patch(
            "services.worker.app.main.diagnose_failed_order",
            new=AsyncMock(),
        ) as diagnose:
            await run_order(compiled_graph, "order-1", "thread-1")

        mark_failed.assert_awaited_once_with("order-1", "courier unavailable", ANY)
        diagnose.assert_awaited_once_with(failed_order)
