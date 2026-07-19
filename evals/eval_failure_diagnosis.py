import os

from braintrust import Eval

from evals.failure_diagnosis_cases import FAILURE_DIAGNOSIS_CASES
from evals.failure_diagnosis_scorers import (
    category_accuracy,
    retry_decision_accuracy,
    structured_output_validity,
    uncertainty_calibration,
)
from services.worker.app import ai_diagnosis


async def run_failure_diagnosis(context: dict) -> dict:
    diagnosis = await ai_diagnosis.diagnose_failure(context)
    if diagnosis is None:
        raise RuntimeError("OPENAI_API_KEY is required to run the failure-diagnosis eval")
    return diagnosis.model_dump(mode="json")


Eval(
    os.environ.get("BRAINTRUST_PROJECT", "My Project"),
    experiment_name=f"{ai_diagnosis.MODEL}-{ai_diagnosis.PROMPT_VERSION}",
    data=FAILURE_DIAGNOSIS_CASES,
    task=run_failure_diagnosis,
    scores=[
        category_accuracy,
        retry_decision_accuracy,
        structured_output_validity,
        uncertainty_calibration,
    ],
    metadata={
        "feature": "failed-order-diagnosis",
        "model": ai_diagnosis.MODEL,
        "prompt_version": ai_diagnosis.PROMPT_VERSION,
        "dataset_version": "failure-cases-v1",
    },
    max_concurrency=int(os.environ.get("BRAINTRUST_EVAL_CONCURRENCY", "3")),
    trial_count=int(os.environ.get("BRAINTRUST_TRIAL_COUNT", "1")),
)
