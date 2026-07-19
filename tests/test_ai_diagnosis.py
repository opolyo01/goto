import os
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from services.worker.app import ai_diagnosis


class AiDiagnosisTests(unittest.IsolatedAsyncioTestCase):
    def test_configures_braintrust_logger_for_project_id(self):
        logger = object()
        with (
            patch.dict(os.environ, {"BRAINTRUST_API_KEY": "bt-test-key"}),
            patch.object(ai_diagnosis, "BRAINTRUST_PROJECT_ID", "project-123"),
            patch.object(ai_diagnosis, "_logger", None),
            patch.object(ai_diagnosis, "_tracing_init_attempted", False),
            patch.object(ai_diagnosis.braintrust, "init_logger", return_value=logger) as init_logger,
        ):
            result = ai_diagnosis.configure_tracing()

        self.assertIs(result, logger)
        init_logger.assert_called_once_with(api_key="bt-test-key", project_id="project-123")

    def test_braintrust_initialization_failure_is_non_fatal(self):
        with (
            patch.dict(os.environ, {"BRAINTRUST_API_KEY": "bt-test-key"}),
            patch.object(ai_diagnosis, "_logger", None),
            patch.object(ai_diagnosis, "_tracing_init_attempted", False),
            patch.object(ai_diagnosis.braintrust, "init_logger", side_effect=RuntimeError("offline")),
        ):
            result = ai_diagnosis.configure_tracing()

        self.assertIsNone(result)

    async def test_no_api_key_disables_diagnosis(self):
        with patch.dict(os.environ, {}, clear=True), patch.object(ai_diagnosis, "_get_client") as get_client:
            result = await ai_diagnosis.diagnose_failure({"order": {"status": "FAILED"}})

        self.assertIsNone(result)
        get_client.assert_not_called()

    async def test_returns_validated_structured_diagnosis(self):
        expected = ai_diagnosis.FailureDiagnosis(
            category="transient_downstream",
            summary="Courier service timed out after repeated attempts.",
            likely_cause="The courier dependency was temporarily unavailable.",
            evidence=["The final error is a courier connection timeout."],
            recommended_action="Restore courier health, then retry the order.",
            retry_recommended=True,
            confidence=0.82,
        )
        parse = AsyncMock(return_value=SimpleNamespace(output_parsed=expected))
        client = SimpleNamespace(responses=SimpleNamespace(parse=parse))

        with patch.dict(os.environ, {"OPENAI_API_KEY": "test-key"}), patch.object(
            ai_diagnosis, "_get_client", return_value=client
        ):
            result = await ai_diagnosis.diagnose_failure(
                {"order": {"status": "FAILED", "last_error": "courier timeout"}}
            )

        self.assertEqual(result, expected)
        self.assertIs(parse.await_args.kwargs["text_format"], ai_diagnosis.FailureDiagnosis)
        self.assertEqual(parse.await_args.kwargs["model"], ai_diagnosis.MODEL)


if __name__ == "__main__":
    unittest.main()
