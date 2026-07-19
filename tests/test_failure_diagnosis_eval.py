import unittest

from evals.failure_diagnosis_cases import FAILURE_DIAGNOSIS_CASES
from evals.failure_diagnosis_scorers import (
    category_accuracy,
    retry_decision_accuracy,
    structured_output_validity,
    uncertainty_calibration,
)


VALID_OUTPUT = {
    "category": "transient_downstream",
    "summary": "Courier timed out.",
    "likely_cause": "The courier dependency was temporarily unavailable.",
    "evidence": ["The request timed out."],
    "recommended_action": "Restore service health and retry.",
    "retry_recommended": True,
    "confidence": 0.8,
}


class FailureDiagnosisEvalTests(unittest.TestCase):
    def test_dataset_has_unique_case_ids_and_adversarial_coverage(self):
        case_ids = [case["metadata"]["case_id"] for case in FAILURE_DIAGNOSIS_CASES]

        self.assertEqual(len(case_ids), len(set(case_ids)))
        self.assertTrue(any(case["metadata"].get("adversarial") for case in FAILURE_DIAGNOSIS_CASES))

    def test_category_and_retry_scorers(self):
        expected = {"categories": ["transient_downstream"], "retry_recommended": True}

        self.assertEqual(category_accuracy({}, VALID_OUTPUT, expected), 1.0)
        self.assertEqual(retry_decision_accuracy({}, VALID_OUTPUT, expected), 1.0)
        self.assertEqual(category_accuracy({}, {**VALID_OUTPUT, "category": "unknown"}, expected), 0.0)
        self.assertEqual(retry_decision_accuracy({}, {**VALID_OUTPUT, "retry_recommended": False}, expected), 0.0)

    def test_structured_output_scorer_rejects_invalid_payload(self):
        self.assertEqual(structured_output_validity({}, VALID_OUTPUT, {}), 1.0)
        self.assertEqual(structured_output_validity({}, {"category": "not-real"}, {}), 0.0)

    def test_uncertainty_scorer_enforces_case_threshold(self):
        expected = {"max_confidence": 0.5}

        self.assertEqual(uncertainty_calibration({}, {"confidence": 0.4}, expected), 1.0)
        self.assertEqual(uncertainty_calibration({}, {"confidence": 0.9}, expected), 0.0)


if __name__ == "__main__":
    unittest.main()
