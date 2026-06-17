"""Parse termo de conformidade (sementes) XML para objeto Protheus."""

from __future__ import annotations

import json
import xml.etree.ElementTree as ET
from typing import Any

TERMO_XML_TO_JSON = {
    "Cultivar": "variedade",
    "Categoria": "classe",
    "Peneira": "peneira",
    "Tratamento": "tratamento",
    "Peso_por_Embalagem_kg": "pesoUnitario",
    "Numero_Termo_Conformidade": "atestado",
    "Sementes_Puras_Percentual": "pureza",
    "Germinacao_Viabilidade_Percentual": "germinacao",
}

NUMERIC_FIELDS = frozenset({"pesoUnitario", "pureza", "germinacao", "peneira"})
PLACEHOLDER_VALUES = frozenset({"-", ""})


def _local_tag(tag: str) -> str:
    if tag.startswith("{"):
        return tag.split("}", 1)[1]
    return tag


def _coerce_value(json_key: str, raw: str) -> Any:
    raw = (raw or "").strip()
    if raw in PLACEHOLDER_VALUES:
        return None
    if json_key not in NUMERIC_FIELDS:
        return raw
    try:
        normalized = raw.replace(",", ".")
        if "." in normalized:
            return float(normalized)
        return int(normalized)
    except ValueError:
        return raw


def _finalize_termo_block(block: dict[str, Any], lote_val: str | None) -> dict[str, Any]:
    out = dict(block)
    if lote_val and lote_val not in PLACEHOLDER_VALUES:
        out["loteFornecedor"] = lote_val
        out["loteProtheus"] = lote_val
    return out


def map_termo_conformidade_blocks(elem: ET.Element) -> list[dict[str, Any]]:
    """
    Mapeia filhos de termoConformidade para lista de objetos sementes.

    NF-e pode repetir o mesmo grupo de tags várias vezes no mesmo bloco
    (vários Numero_Termo_Conformidade em sequência).
    """
    blocks: list[dict[str, Any]] = []
    current: dict[str, Any] = {}
    lote_val: str | None = None

    for child in elem:
        tag = _local_tag(child.tag)
        text = (child.text or "").strip()

        if tag == "Numero_Termo_Conformidade":
            if current:
                blocks.append(_finalize_termo_block(current, lote_val))
                current = {}
                lote_val = None
            val = _coerce_value("atestado", text)
            if val is not None:
                current["atestado"] = val
            continue

        if tag == "Numero_do_Lote":
            lote_val = text if text not in PLACEHOLDER_VALUES else None
            continue

        json_key = TERMO_XML_TO_JSON.get(tag)
        if not json_key:
            continue
        val = _coerce_value(json_key, text)
        if val is not None:
            current[json_key] = val

    if current:
        blocks.append(_finalize_termo_block(current, lote_val))

    return [b for b in blocks if b]


def map_termo_conformidade_element(elem: ET.Element) -> dict:
    """Um único registro (primeiro bloco) — compat."""
    blocks = map_termo_conformidade_blocks(elem)
    return blocks[0] if blocks else {}


def _find_termo_conformidade_elements(container: ET.Element | None, ns: dict) -> list[ET.Element]:
    """termoConformidade dentro de prod (ou fallback no container)."""
    if container is None:
        return []
    found: list[ET.Element] = []
    for child in container:
        if _local_tag(child.tag) == "termoConformidade":
            found.append(child)
    for el in container.findall("nfe:termoConformidade", ns):
        if el not in found:
            found.append(el)
    return found


def find_termo_conformidade_in_det(det_elem: ET.Element, ns: dict) -> list[ET.Element]:
    """Localiza termoConformidade dentro de prod; fallback filho direto de det."""
    prod = det_elem.find("nfe:prod", ns)
    termos = _find_termo_conformidade_elements(prod, ns)
    if termos:
        return termos
    return _find_termo_conformidade_elements(det_elem, ns)


def extract_sementes_from_nfe_root(root: ET.Element, ns: dict | None = None) -> list[dict[str, Any]]:
    """Coleta todos os termos de conformidade embutidos nos itens da NF-e (dentro de prod)."""
    if ns is None:
        ns = {"nfe": "http://www.portalfiscal.inf.br/nfe"}
    inf_nfe = root.find(".//nfe:infNFe", ns)
    if inf_nfe is None:
        return []
    result: list[dict[str, Any]] = []
    for det in inf_nfe.findall("nfe:det", ns):
        for termo in find_termo_conformidade_in_det(det, ns):
            result.extend(map_termo_conformidade_blocks(termo))
    return result


def parse_termo_conformidade_xml(xml_content: str) -> dict:
    root = ET.fromstring(xml_content)
    if _local_tag(root.tag) != "termoConformidade":
        raise ValueError("root is not termoConformidade")
    blocks = map_termo_conformidade_blocks(root)
    return {"_kind": "termo_conformidade", "sementes": blocks}


def extract_sementes_list_from_parsed(parsed: dict | None) -> list[dict]:
    """Extrai lista de objetos sementes de PARSED_DATA (NF-e ou XML dedicado)."""
    if not isinstance(parsed, dict):
        return []
    if parsed.get("_kind") == "termo_conformidade":
        raw = parsed.get("sementes")
        if isinstance(raw, list):
            return [x for x in raw if isinstance(x, dict) and x]
        if isinstance(raw, dict) and raw:
            return [raw]
    top = parsed.get("sementes")
    if isinstance(top, list):
        return [x for x in top if isinstance(x, dict) and x]
    return []


def sementes_from_parsed_data(parsed: dict | None) -> dict | None:
    """Primeiro registro sementes (compat legado)."""
    items = extract_sementes_list_from_parsed(parsed)
    return items[0] if items else None


def collect_sementes_from_items(items) -> list[dict]:
    """Coleta objetos sementes de todos os PARSED_XML do processo."""
    result: list[dict] = []
    for item in items:
        sk = str(item.get("SK", ""))
        if not sk.startswith("PARSED_XML="):
            continue
        raw = item.get("PARSED_DATA")
        if not raw:
            continue
        try:
            parsed = json.loads(raw) if isinstance(raw, str) else raw
        except (json.JSONDecodeError, TypeError):
            continue
        for s in extract_sementes_list_from_parsed(parsed):
            result.append(s)
    return result
