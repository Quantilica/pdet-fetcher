"""Testes dos contratos de colunas tipados empacotados no pdet-fetcher."""

from __future__ import annotations

import csv
from importlib import resources
from pathlib import Path

import pytest

pytest.importorskip("quantilica.analytics.schema")

from quantilica.analytics.lake_nomes import verificar_nome
from quantilica.analytics.schema import fold_name

from pdet_fetcher.lake import CONTRACTS_DIR, CONTRACTS_PACKAGE, SPECS, contrato

FIXTURES = Path(__file__).parent / "fixtures"


def _dedup_headers(raw_cols: list[str]) -> list[str]:
    seen: dict[str, int] = {}
    out: list[str] = []
    for col in raw_cols:
        name = col.strip()
        n = seen.get(name, 0)
        seen[name] = n + 1
        out.append(name if n == 0 else f"{name}_{n}")
    return out


def test_todos_os_sete_datasets_tem_contrato_valido() -> None:
    pasta = resources.files(CONTRACTS_PACKAGE) / CONTRACTS_DIR
    arquivos = sorted(
        p.name for p in pasta.iterdir() if p.name.endswith(".columns.toml")
    )
    assert len(arquivos) == 7
    assert {a.removesuffix(".columns.toml") for a in arquivos} == set(SPECS)

    for dataset_id in sorted(SPECS):
        dc = contrato(dataset_id)
        dc.check_definition()
        _ = dc.to_arrow_schema()
        _ = dc.to_polars_schema()
        assert dc.version == 2
        for campo in dc.fields:
            assert verificar_nome(campo.name) == [], (
                f"{dataset_id}.{campo.name}: {verificar_nome(campo.name)}"
            )


def test_rais_vinculos_cobre_todos_os_cabecalhos_historicos() -> None:
    dc = contrato("rais-vinculos")
    por_chave = {
        fold_name(src): campo.name
        for campo in dc.fields
        for src in (campo.source_names or (campo.name,))
    }
    tsv = FIXTURES / "rais_vinculos_headers.tsv"
    for linha in tsv.read_text(encoding="utf-8").splitlines():
        if not linha.strip() or linha.startswith("#"):
            continue
        ano, cabecalho = linha.split("\t", 1)
        brutas = (
            next(csv.reader([cabecalho], delimiter=","))
            if ano == "2024"
            else cabecalho.split(";")
        )
        extras = [c for c in _dedup_headers(brutas) if fold_name(c) not in por_chave]
        assert extras == [], f"ano {ano}: colunas sem contrato {extras}"
