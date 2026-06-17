"""Montagem do feedback de prévia (mesma rota send_feedback, preview=true)."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

try:
    from utils.bedrock_success_summary import generate_success_feedback_summary_with_bedrock
    from utils.ritm_metadata import load_ritm_for_process
except ImportError:
    from bedrock_success_summary import generate_success_feedback_summary_with_bedrock  # type: ignore
    from ritm_metadata import load_ritm_for_process  # type: ignore


def _parse_json_field(raw: Any) -> Any:
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return raw
    return raw


def _failed_rules_summary(failed_rules: list[dict]) -> list[dict]:
    out: list[dict] = []
    for idx, rule in enumerate(failed_rules, 1):
        out.append(
            {
                "regra_numero": idx,
                "nome_regra": rule.get("rule", "Desconhecida"),
                "mensagem": rule.get("message", "Sem mensagem"),
                "valor_danfe": rule.get("danfe_value", "N/A"),
                "total_comparacoes": len(rule.get("comparisons") or []),
            }
        )
    return out


def build_preview_callback_payload(
    *,
    process_id: str,
    metadata: dict,
    validation_status: str,
    failed_rules: list[dict] | None = None,
    payload_req: dict | None = None,
    header_req: dict | None = None,
    ritm: str | None = None,
) -> dict[str, Any]:
    """Payload POST .../preview-response/{process_id}."""
    passed = validation_status == "PASSED"
    iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    process_type = metadata.get("PROCESS_TYPE")

    details: dict[str, Any] = {
        "status": "PREVIEW" if passed else "PREVIEW_VALIDATION_FAILED",
        "validation_status": validation_status,
        "process_type": process_type,
        "timestamp": iso,
    }

    if passed and payload_req:
        details["payload_req"] = payload_req
        if header_req:
            details["header_req"] = header_req
    elif not passed:
        rules = failed_rules or []
        details["failed_rules"] = rules
        details["failed_rules_summary"] = _failed_rules_summary(rules)
        details["payload_req"] = None

    body: dict[str, Any] = {
        "success": passed,
        "preview": True,
        "process_id": process_id,
        "details": details,
    }
    if ritm is not None:
        body["ritm"] = ritm

    bedrock_input = {"process_id": process_id, "success": passed, "details": details}
    if ritm is not None:
        bedrock_input["ritm"] = ritm
    try:
        if passed:
            summary = generate_success_feedback_summary_with_bedrock(bedrock_input)
        else:
            from utils.bedrock_error_summary import generate_error_summary_with_bedrock

            summary = generate_error_summary_with_bedrock(bedrock_input)
        if summary:
            body["response_summary"] = summary
    except Exception:
        pass

    return body


def is_preview_feedback_event(event: dict | None) -> bool:
    if not isinstance(event, dict):
        return False
    if event.get("preview"):
        return True
    return event.get("validation_status") in ("PASSED", "FAILED")


def persist_preview_status(table, process_id: str, validation_status: str) -> str:
    """Atualiza METADATA após prévia; retorna novo STATUS."""
    iso = datetime.now(timezone.utc).isoformat()
    new_status = "PREVIEW" if validation_status == "PASSED" else "PREVIEW_VALIDATION_FAILED"
    pk = f"PROCESS#{process_id}"
    table.update_item(
        Key={"PK": pk, "SK": "METADATA"},
        UpdateExpression=(
            "SET #st = :st, PREVIEW_VALIDATION_STATUS = :pvs, updated_at = :ts "
            "REMOVE EXECUTION_MODE"
        ),
        ExpressionAttributeNames={"#st": "STATUS"},
        ExpressionAttributeValues={
            ":st": new_status,
            ":pvs": validation_status,
            ":ts": iso,
        },
    )
    return new_status


def resolve_preview_feedback_event(event: dict, table) -> dict[str, Any]:
    """
    Monta payload do send_feedback para prévia (preview=true, mesma URL de feedback).
    Chamado pelo Step Functions com validation_status PASSED ou FAILED.
    """
    process_id = event.get("process_id")
    if not process_id:
        raise ValueError("process_id is required for preview feedback")

    ctx = load_preview_context_from_dynamo(table, process_id)
    metadata = ctx["metadata"]
    validation_status = event.get("validation_status") or ctx["validation_status"]
    failed_rules = event.get("failed_rules") or ctx["failed_rules"]

    new_status = persist_preview_status(table, process_id, validation_status)
    payload = build_preview_callback_payload(
        process_id=process_id,
        metadata=metadata,
        validation_status=validation_status,
        failed_rules=failed_rules,
        payload_req=ctx["payload_req"],
        header_req=ctx["header_req"],
        ritm=ctx["ritm"],
    )
    payload["preview_status"] = new_status
    table.update_item(
        Key={"PK": f"PROCESS#{process_id}", "SK": "METADATA"},
        UpdateExpression="SET preview_callback_payload = :cb",
        ExpressionAttributeValues={
            ":cb": json.dumps(payload, ensure_ascii=False, default=str),
        },
    )
    return payload


def load_preview_context_from_dynamo(table, process_id: str) -> dict[str, Any]:
    """Lê METADATA + última VALIDATION# para montar feedback de prévia."""
    pk = f"PROCESS#{process_id}"
    meta_resp = table.get_item(Key={"PK": pk, "SK": "METADATA"})
    metadata = meta_resp.get("Item") or {}

    val_resp = table.query(
        KeyConditionExpression="PK = :pk AND begins_with(SK, :sk)",
        ExpressionAttributeValues={":pk": pk, ":sk": "VALIDATION#"},
    )
    val_items = val_resp.get("Items") or []
    latest_val = max(val_items, key=lambda x: x.get("TIMESTAMP", 0)) if val_items else {}

    validation_status = latest_val.get("VALIDATION_STATUS") or metadata.get(
        "PREVIEW_VALIDATION_STATUS", "PASSED"
    )
    failed_rules: list[dict] = []
    if validation_status == "FAILED":
        raw = latest_val.get("VALIDATION_RESULTS")
        parsed = _parse_json_field(raw)
        if isinstance(parsed, list):
            failed_rules = [r for r in parsed if r.get("status") == "FAILED"]

    payload_req = _parse_json_field(metadata.get("protheus_request_payload"))
    if not isinstance(payload_req, dict):
        payload_req = None

    header_req = _parse_json_field(metadata.get("preview_protheus_headers"))
    if not isinstance(header_req, dict):
        header_req = None

    ritm = load_ritm_for_process(table, process_id)

    return {
        "metadata": metadata,
        "validation_status": validation_status,
        "failed_rules": failed_rules,
        "payload_req": payload_req,
        "header_req": header_req,
        "ritm": ritm,
    }

