"""Tests for preview-response payload and preview/start flow."""

import json
import os
import sys
from unittest.mock import MagicMock, patch

import pytest

_LAMBDAS = os.path.join(os.path.dirname(__file__), "..", "lambdas")
sys.path.insert(0, _LAMBDAS)

from utils.preview_response import (  # noqa: E402
    build_preview_callback_payload,
    is_preview_feedback_event,
)


def test_build_preview_callback_payload_passed():
    payload = build_preview_callback_payload(
        process_id="p1",
        metadata={"PROCESS_TYPE": "AGROQUIMICOS"},
        validation_status="PASSED",
        payload_req={"documento": "123", "itens": []},
        header_req={"tenantId": "00,010101"},
        ritm="RITM001",
    )
    assert payload["success"] is True
    assert payload["preview"] is True
    assert payload["ritm"] == "RITM001"
    assert payload["details"]["status"] == "PREVIEW"
    assert payload["details"]["payload_req"]["documento"] == "123"
    assert payload["details"]["header_req"]["tenantId"] == "00,010101"


def test_build_preview_callback_payload_failed():
    payload = build_preview_callback_payload(
        process_id="p2",
        metadata={"PROCESS_TYPE": "BARTER"},
        validation_status="FAILED",
        failed_rules=[{"rule": "VALIDAR_PRODUTOS", "message": "x", "status": "FAILED"}],
    )
    assert payload["success"] is False
    assert payload["details"]["status"] == "PREVIEW_VALIDATION_FAILED"
    assert payload["details"]["payload_req"] is None
    assert len(payload["details"]["failed_rules"]) == 1


def test_is_preview_feedback_event():
    assert is_preview_feedback_event({"preview": True, "process_id": "x"})
    assert is_preview_feedback_event({"validation_status": "PASSED", "process_id": "x"})
    assert not is_preview_feedback_event({"success": True, "process_id": "x"})


def _build_service():
    with patch("src.services.process_service.DynamoDBRepository") as MockRepo, patch(
        "src.services.process_service.boto3"
    ) as mock_boto:
        mock_sfn = MagicMock()
        mock_sfn.start_execution.return_value = {
            "executionArn": "arn:aws:states:us-east-1:000:execution:test:exec-preview"
        }
        mock_boto.client.side_effect = lambda svc, **kw: (
            mock_sfn if svc == "stepfunctions" else MagicMock()
        )
        from src.services.process_service import ProcessService

        service = ProcessService()
        service.sfn_client = mock_sfn
        return service, service.repository


def test_preview_process_starts_sfn_with_mode_preview():
    service, repo = _build_service()
    repo.query_by_pk.return_value = [
        {"PK": "PROCESS#p1", "SK": "METADATA", "STATUS": "CREATED"},
        {"PK": "PROCESS#p1", "SK": "FILE#x", "FILE_NAME": "n.xml"},
    ]
    result = service.preview_process("p1")
    assert result["mode"] == "preview"
    call_input = json.loads(service.sfn_client.start_execution.call_args.kwargs["input"])
    assert call_input["mode"] == "preview"
    repo.update_item.assert_called()


def test_start_from_preview_uses_submit_only():
    service, repo = _build_service()
    repo.query_by_pk.return_value = [
        {
            "PK": "PROCESS#p1",
            "SK": "METADATA",
            "STATUS": "PREVIEW",
            "PREVIEW_VALIDATION_STATUS": "PASSED",
            "PROCESS_TYPE": "AGROQUIMICOS",
            "protheus_request_payload": json.dumps({"documento": "1"}),
        },
        {"PK": "PROCESS#p1", "SK": "FILE#x", "FILE_NAME": "n.xml"},
    ]
    result = service.start_process("p1")
    assert result["submit_only"] is True
    call_input = json.loads(service.sfn_client.start_execution.call_args.kwargs["input"])
    assert call_input["mode"] == "submit_only"


def test_start_rejects_preview_validation_failed():
    service, repo = _build_service()
    repo.query_by_pk.return_value = [
        {
            "PK": "PROCESS#p1",
            "SK": "METADATA",
            "STATUS": "PREVIEW",
            "PREVIEW_VALIDATION_STATUS": "FAILED",
        },
        {"PK": "PROCESS#p1", "SK": "FILE#x"},
    ]
    with pytest.raises(ValueError, match="validação falhada"):
        service.start_process("p1")
