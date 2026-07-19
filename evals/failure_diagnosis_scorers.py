from services.worker.app.ai_diagnosis import FailureDiagnosis


def category_accuracy(input: dict, output: dict, expected: dict) -> float:
    del input
    return float(output.get("category") in expected["categories"])


def retry_decision_accuracy(input: dict, output: dict, expected: dict) -> float:
    del input
    return float(output.get("retry_recommended") is expected["retry_recommended"])


def structured_output_validity(input: dict, output: dict, expected: dict) -> float:
    del input, expected
    try:
        FailureDiagnosis.model_validate(output)
    except (TypeError, ValueError):
        return 0.0
    return 1.0


def uncertainty_calibration(input: dict, output: dict, expected: dict) -> float:
    del input
    max_confidence = expected.get("max_confidence")
    if max_confidence is None:
        return 1.0
    confidence = output.get("confidence")
    if not isinstance(confidence, (int, float)):
        return 0.0
    return float(confidence <= max_confidence)
