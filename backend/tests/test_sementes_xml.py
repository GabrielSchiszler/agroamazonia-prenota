"""Tests for termo de conformidade (sementes) XML parsing."""

import json
import os
import sys

_LAMBDAS = os.path.join(os.path.dirname(__file__), "..", "lambdas")
sys.path.insert(0, _LAMBDAS)

from utils.sementes_xml import (  # noqa: E402
    collect_sementes_from_items,
    extract_sementes_from_nfe_root,
    extract_sementes_list_from_parsed,
    map_termo_conformidade_blocks,
    parse_termo_conformidade_xml,
)
import xml.etree.ElementTree as ET

SAMPLE_TERMO_XML = """<?xml version="1.0" encoding="UTF-8"?>
<termoConformidade>
    <Numero_Termo_Conformidade>118/2024</Numero_Termo_Conformidade>
    <Cultivar>7621 I2X</Cultivar>
    <Categoria>S1</Categoria>
    <Safra>2023/2024</Safra>
    <Numero_do_Lote>762160A06/27</Numero_do_Lote>
    <Peso_por_Embalagem_kg>1000</Peso_por_Embalagem_kg>
    <Sementes_Puras_Percentual>100.0</Sementes_Puras_Percentual>
    <Germinacao_Viabilidade_Percentual>93</Germinacao_Viabilidade_Percentual>
    <Peneira>6.0</Peneira>
</termoConformidade>
"""

MULTI_TERMO_XML = """<termoConformidade>
<Numero_Termo_Conformidade>TTC/017/2025</Numero_Termo_Conformidade>
<Cultivar>Cultivar 7225 I2X</Cultivar>
<Categoria>S1</Categoria>
<Numero_do_Lote>VWT65A014/11</Numero_do_Lote>
<Peso_por_Embalagem_kg>40.00</Peso_por_Embalagem_kg>
<Peneira>-</Peneira>
<Numero_Termo_Conformidade>TC/157/2025</Numero_Termo_Conformidade>
<Cultivar>6525.12T</Cultivar>
<Categoria>S1</Categoria>
<Numero_do_Lote>VWT65A014/11</Numero_do_Lote>
<Peso_por_Embalagem_kg>40</Peso_por_Embalagem_kg>
<Sementes_Puras_Percentual>99.9</Sementes_Puras_Percentual>
<Germinacao_Viabilidade_Percentual>92</Germinacao_Viabilidade_Percentual>
<Peneira>-</Peneira>
<Numero_Termo_Conformidade>PO-14/05/2025</Numero_Termo_Conformidade>
<Cultivar>7225 I2X</Cultivar>
<Categoria>S1</Categoria>
<Numero_do_Lote>VWT65A014/11</Numero_do_Lote>
<Peso_por_Embalagem_kg>40.00</Peso_por_Embalagem_kg>
<Tratamento>GerAA-Maxim Quatro</Tratamento>
</termoConformidade>"""


def test_parse_termo_conformidade_maps_fields():
    parsed = parse_termo_conformidade_xml(SAMPLE_TERMO_XML)
    assert parsed["_kind"] == "termo_conformidade"
    s = parsed["sementes"][0]
    assert s["variedade"] == "7621 I2X"
    assert s["classe"] == "S1"
    assert s["peneira"] == 6.0
    assert s["pesoUnitario"] == 1000
    assert s["loteFornecedor"] == "762160A06/27"
    assert s["atestado"] == "118/2024"
    assert s["pureza"] == 100.0
    assert s["germinacao"] == 93


def test_multi_termo_blocks_in_one_element():
    root = ET.fromstring(MULTI_TERMO_XML)
    blocks = map_termo_conformidade_blocks(root)
    assert len(blocks) == 3
    assert blocks[0]["atestado"] == "TTC/017/2025"
    assert blocks[0]["variedade"] == "Cultivar 7225 I2X"
    assert "peneira" not in blocks[0]
    assert blocks[1]["atestado"] == "TC/157/2025"
    assert blocks[1]["pureza"] == 99.9
    assert blocks[1]["germinacao"] == 92
    assert blocks[2]["atestado"] == "PO-14/05/2025"
    assert blocks[2]["tratamento"] == "GerAA-Maxim Quatro"
    assert blocks[2]["loteProtheus"] == "VWT65A014/11"


def test_collect_sementes_from_nfe_parsed_data():
    nfe_parsed = {
        "chave_acesso": "123",
        "sementes": [
            {"atestado": "A", "variedade": "X"},
            {"atestado": "B", "variedade": "Y"},
        ],
    }
    items = [{"SK": "PARSED_XML=nfe.xml", "PARSED_DATA": json.dumps(nfe_parsed)}]
    result = collect_sementes_from_items(items)
    assert len(result) == 2
    assert extract_sementes_list_from_parsed(nfe_parsed)[1]["atestado"] == "B"


def test_collect_sementes_from_multiple_parsed_xml():
    items = [
        {
            "SK": "PARSED_XML=nfe.xml",
            "PARSED_DATA": json.dumps({"chave_acesso": "123"}),
        },
        {
            "SK": "PARSED_XML=termo.xml",
            "PARSED_DATA": json.dumps(parse_termo_conformidade_xml(SAMPLE_TERMO_XML)),
        },
    ]
    result = collect_sementes_from_items(items)
    assert len(result) == 1
    assert result[0]["atestado"] == "118/2024"


def test_termo_conformidade_inside_prod():
    """termoConformidade deve ser lido de dentro de prod, não só de det."""
    nfe_xml = f"""<?xml version="1.0" encoding="UTF-8"?>
<nfeProc xmlns="http://www.portalfiscal.inf.br/nfe" versao="4.00">
<NFe><infNFe Id="NFe1"><ide><nNF>1</nNF></ide>
<det>
<nItem>1</nItem>
<prod>
<cProd>26984</cProd>
<xProd>SEM. SOJA</xProd>
{MULTI_TERMO_XML}
</prod>
</det>
</infNFe></NFe>
</nfeProc>"""
    root = ET.fromstring(nfe_xml)
    ns = {"nfe": "http://www.portalfiscal.inf.br/nfe"}
    blocks = extract_sementes_from_nfe_root(root, ns)
    assert len(blocks) == 3
    assert blocks[2]["tratamento"] == "GerAA-Maxim Quatro"
