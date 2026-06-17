"""Testes do feedback de falha externa."""

import json
from unittest.mock import MagicMock, patch

import pytest

from src.services.feedback_service import (
    build_send_feedback_payload,
    build_update_metrics_payload,
    build_error_info,
)


def test_build_send_feedback_payload_matches_pipeline():
    err = build_error_info("Processo não encontrado", error_code="HTTP_404")
    payload = build_send_feedback_payload("pid-1", err)
    assert payload["success"] is False
    assert payload["process_id"] == "pid-1"
    assert payload["details"]["status"] == "LAMBDA_ERROR"
    assert payload["details"]["error_details"]["Error"] == "Processo não encontrado"
    assert "HTTP_404" in payload["details"]["error_details"]["Cause"]


def test_build_update_metrics_payload_failed():
    err = build_error_info("falha integração")
    payload = build_update_metrics_payload("pid-1", err)
    assert payload["status"] == "FAILED"
    assert payload["error"]["Error"] == "falha integração"
    assert payload["failure_result"] == {}


def _service():
    with patch("src.services.feedback_service.DynamoDBRepository") as MockRepo, patch(
        "src.services.feedback_service.boto3"
    ) as mock_boto:
        mock_lambda = MagicMock()
        mock_boto.client.return_value = mock_lambda
        from src.services.feedback_service import FeedbackService

        svc = FeedbackService()
        svc._lambda = mock_lambda
        svc._repository = MockRepo.return_value
        return svc, mock_lambda


def test_send_failure_feedback_invokes_metrics_and_feedback():
    svc, mock_lambda = _service()
    svc._repository.get_item.return_value = {
        "STATUS": "CREATED",
        "PROCESS_TYPE": "AGROQUIMICOS",
        "START_TIME": "2026-06-12T10:00:00Z",
    }

    def _invoke(**kwargs):
        fn = kwargs["FunctionName"]
        if "update-metrics" in fn:
            body = {"statusCode": 200, "process_id": "pid-1"}
        else:
            body = {"feedback_sent": True, "process_id": "pid-1"}
        return {"Payload": MagicMock(read=lambda: json.dumps(body).encode())}

    mock_lambda.invoke.side_effect = _invoke

    with patch.dict(
        "os.environ",
        {
            "SEND_FEEDBACK_FUNCTION_NAME": "lambda-send-feedback-dev",
            "UPDATE_METRICS_FUNCTION_NAME": "lambda-update-metrics-dev",
        },
        clear=False,
    ):
        out = svc.send_failure_feedback(
            "pid-1",
            message="Processo não encontrado",
            error_code="HTTP_404",
        )

    assert out["feedback_sent"] is True
    assert out["metrics_updated"] is True
    assert mock_lambda.invoke.call_count == 2
    calls = mock_lambda.invoke.call_args_list
    metrics_event = json.loads(calls[0].kwargs["Payload"].decode())
    feedback_event = json.loads(calls[1].kwargs["Payload"].decode())
    assert metrics_event["status"] == "FAILED"
    assert feedback_event["details"]["status"] == "LAMBDA_ERROR"


def test_send_failure_feedback_requires_process_id():
    svc, _ = _service()
    with pytest.raises(ValueError, match="process_id"):
        svc.send_failure_feedback("", message="x")
