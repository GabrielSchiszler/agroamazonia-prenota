"""Regra PTP: 1 lote → qCom; 2+ lotes → qLote por rastro."""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "lambdas"))

from send_to_protheus.handler import process_produtos_with_lotes  # noqa: E402


def _run(produto_xml, codigo="COD1"):
    filtrados = [(0, produto_xml, {"pedidoErp": "P1"}, codigo)]
    out = process_produtos_with_lotes(filtrados, {}, {})
    return out


def test_um_lote_usa_qcom_mesmo_com_qlote_diferente():
    produto = {
        "quantidade": 240.0,
        "descricao": "PROD A",
        "rastro": [{"lote": "2619123", "quantidade": 200.0}],
    }
    out = _run(produto)
    assert len(out) == 1
    assert out[0]["quantidade"] == 240.0
    assert out[0]["lote"]["numero"] == "2619123"
    assert out[0]["lote"]["quantidade"] == 200.0


def test_um_lote_sem_qlote_usa_qcom():
    produto = {
        "quantidade": 504.0,
        "descricao": "PROD B",
        "rastro": [{"lote": "2604035"}],
    }
    out = _run(produto)
    assert len(out) == 1
    assert out[0]["quantidade"] == 504.0
    assert "quantidade" not in out[0]["lote"]


def test_multiplos_lotes_usa_qlote_cada_rastro():
    produto = {
        "quantidade": 1500.0,
        "descricao": "PRIMER",
        "rastro": [
            {"lote": "2605710", "quantidade": 977.0},
            {"lote": "2609938", "quantidade": 190.0},
            {"lote": "2610618", "quantidade": 333.0},
        ],
    }
    out = _run(produto)
    assert len(out) == 3
    assert [x["quantidade"] for x in out] == [977.0, 190.0, 333.0]
    assert [x["lote"]["numero"] for x in out] == ["2605710", "2609938", "2610618"]
    assert [x["lote"]["quantidade"] for x in out] == [977.0, 190.0, 333.0]


def test_sem_lote_usa_qcom():
    produto = {
        "quantidade": 100.0,
        "descricao": "SEM LOTE",
    }
    out = _run(produto)
    assert len(out) == 1
    assert out[0]["quantidade"] == 100.0
    assert out[0]["lote"] is None
