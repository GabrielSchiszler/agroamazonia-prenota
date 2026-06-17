"""Feedback de falha externa → ServiceNow (send-feedback) + métricas (update-metrics)."""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from typing import Any

import boto3

from src.repositories.dynamodb_repository import DynamoDBRepository

logger = logging.getLogger(__name__)


def _env_suffix() -> str:
    env = (os.environ.get("ENV") or os.environ.get("ENVIRONMENT") or "dev").strip().lower()
    if env == "staging":
        return "stg"
    return env


def _lambda_function_name(resource: str) -> str:
    explicit_key = {
        "send-feedback": "SEND_FEEDBACK_FUNCTION_NAME",
        "update-metrics": "UPDATE_METRICS_FUNCTION_NAME",
    }[resource]
    explicit = (os.environ.get(explicit_key) or "").strip()
    if explicit:
        return explicit
    normalized = resource.replace("_", "-")
    return f"lambda-{normalized}-{_env_suffix()}"


def _invoke_lambda(client, function_name: str, payload: dict[str, Any]) -> dict[str, Any]:
    resp = client.invoke(
        FunctionName=function_name,
        InvocationType="RequestResponse",
        Payload=json.dumps(payload, default=str).encode("utf-8"),
    )
    raw = resp.get("Payload")
    body: dict[str, Any] = {}
    if raw is not None:
        body = json.loads(raw.read().decode("utf-8"))
    if resp.get("FunctionError"):
        raise RuntimeError(f"{function_name} falhou: {body}")
    return body


def build_error_info(
    message: str,
    *,
    error_code: str | None = None,
    source: str | None = None,
    details: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Mesmo shape gravado no METADATA.error_info e usado no send-feedback."""
    err: dict[str, Any] = {
        "type": "LAMBDA_ERROR",
        "message": message,
        "source": (source or "servicenow_integration").strip(),
        "lambda": "external_feedback",
    }
    if error_code:
        err["error_code"] = str(error_code).strip()
    if details:
        err["details"] = details
    return err


def build_send_feedback_payload(process_id: str, error_info: dict[str, Any]) -> dict[str, Any]:
    """Igual ao replay_feedback_only.build_failure_payload (falha pipeline)."""
    iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        cause_str = json.dumps(error_info, default=str, ensure_ascii=False)
    except TypeError:
        cause_str = str(error_info)

    return {
        "process_id": process_id,
        "success": False,
        "details": {
            "status": "LAMBDA_ERROR",
            "timestamp": iso,
            "error_details": {
                "Error": str(error_info.get("message", "FAILED")),
                "Cause": cause_str,
            },
        },
    }


def build_update_metrics_payload(process_id: str, error_info: dict[str, Any]) -> dict[str, Any]:
    """Mesmo evento FAILED usado no fim do Step Functions / resume_sfn_tail."""
    try:
        cause_str = json.dumps(error_info, default=str, ensure_ascii=False)
    except TypeError:
        cause_str = str(error_info)

    return {
        "process_id": process_id,
        "status": "FAILED",
        "protheus_response": {},
        "failure_result": {},
        "error": {
            "Error": str(error_info.get("message", "LAMBDA_ERROR")),
            "Cause": cause_str,
        },
    }


class FeedbackService:
    def __init__(self) -> None:
        self._lambda = boto3.client("lambda")
        self._repository = DynamoDBRepository()

    def send_failure_feedback(
        self,
        process_id: str,
        *,
        message: str,
        error_code: str | None = None,
        source: str | None = None,
        details: dict[str, Any] | None = None,
        process_type: str | None = None,
    ) -> dict[str, Any]:
        process_id = (process_id or "").strip()
        if not process_id:
            raise ValueError("process_id é obrigatório")

        message = (message or "").strip()
        if not message:
            raise ValueError("message é obrigatório")

        error_info = build_error_info(
            message,
            error_code=error_code,
            source=source,
            details=details,
        )

        self._ensure_process_metadata(process_id, process_type)
        self._mark_process_failed(process_id, error_info)

        metrics_payload = build_update_metrics_payload(process_id, error_info)
        feedback_payload = build_send_feedback_payload(process_id, error_info)

        metrics_fn = _lambda_function_name("update-metrics")
        feedback_fn = _lambda_function_name("send-feedback")

        logger.info(
            "[send_failure_feedback] process_id=%s metrics=%s feedback=%s",
            process_id,
            metrics_fn,
            feedback_fn,
        )

        metrics_body = _invoke_lambda(self._lambda, metrics_fn, metrics_payload)
        feedback_body = _invoke_lambda(self._lambda, feedback_fn, feedback_payload)

        return {
            "process_id": process_id,
            "feedback_sent": bool(feedback_body.get("feedback_sent")),
            "skipped": bool(feedback_body.get("skipped")),
            "metrics_updated": True,
            "send_feedback_response": feedback_body,
            "update_metrics_response": metrics_body,
        }

    def _ensure_process_metadata(
        self, process_id: str, process_type: str | None
    ) -> None:
        pk = f"PROCESS#{process_id}"
        item = self._repository.get_item(pk, "METADATA")
        if item:
            if process_type and not item.get("PROCESS_TYPE"):
                self._repository.update_item(
                    pk, "METADATA", {"PROCESS_TYPE": process_type}
                )
            return

        now = datetime.now(timezone.utc)
        ts = int(now.timestamp())
        iso = now.isoformat().replace("+00:00", "Z")
        ptype = (process_type or "UNKNOWN").strip() or "UNKNOWN"

        self._repository.put_item(
            "PROCESS",
            f"PROCESS#{process_id}",
            {"PROCESS_ID": process_id, "TIMESTAMP": ts},
        )
        self._repository.put_item(
            pk,
            "METADATA",
            {
                "STATUS": "CREATED",
                "PROCESS_TYPE": ptype,
                "START_TIME": iso,
                "TIMESTAMP": ts,
            },
        )
        logger.info(
            "[send_failure_feedback] METADATA criado para %s (process_type=%s)",
            process_id,
            ptype,
        )

    def _mark_process_failed(self, process_id: str, error_info: dict[str, Any]) -> None:
        pk = f"PROCESS#{process_id}"
        try:
            self._repository.update_item(
                pk,
                "METADATA",
                {
                    "STATUS": "FAILED",
                    "error_info": json.dumps(error_info, ensure_ascii=False),
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                },
            )
        except Exception as exc:
            logger.warning(
                "[send_failure_feedback] Não foi possível atualizar METADATA: %s", exc
            )
