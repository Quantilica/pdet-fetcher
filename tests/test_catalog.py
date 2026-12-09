"""Catálogo do PDET: grupos, datasets e os padrões de nome do FTP.

O catálogo é estático em ``meta.datasets`` (um dicionário de variações, cada uma com
o diretório e as expressões regulares do nome) e ``fetch.GROUP_DATASETS`` (o que
cada grupo do ``sync`` lista). Os testes travam essa declaração sem rede: a
listagem do FTP, os nomes reais e as versões ficam para os testes de fluxo.
"""

from __future__ import annotations

import re

import pytest

from pdet_fetcher import meta
from pdet_fetcher.fetch import GROUP_DATASETS

_VARIATION_FIELDS = (
    "path",
    "dir_pattern",
    "dir_pattern_groups",
    "fn_pattern",
    "fn_pattern_groups",
)


def _regexes(value):
    if value is None:
        return ()
    if isinstance(value, tuple):
        return value
    return (value,)


def test_group_datasets_cobrem_todos_os_datasets() -> None:
    listados = [ds for datasets in GROUP_DATASETS.values() for ds in datasets]
    assert len(listados) == len(set(listados)), "dataset em mais de um grupo"
    assert set(listados) == set(meta.datasets)


def test_cada_variacao_declara_caminho_e_padroes() -> None:
    for dataset_id, cfg in meta.datasets.items():
        assert cfg["variations"], f"{dataset_id}: sem variações"
        for variation in cfg["variations"]:
            for field in _VARIATION_FIELDS:
                assert field in variation, f"{dataset_id}: variação sem {field}"
            assert variation["path"].startswith(meta.BASE_PATH), (
                f"{dataset_id}: caminho fora da base: {variation['path']!r}"
            )


def test_padroes_de_nome_compilam() -> None:
    for cfg in meta.datasets.values():
        for variation in cfg["variations"]:
            for pattern in _regexes(variation["dir_pattern"]):
                re.compile(pattern)
            re.compile(variation["fn_pattern"])


def test_grupos_de_captura_batem_com_os_padroes() -> None:
    for cfg in meta.datasets.values():
        for variation in cfg["variations"]:
            dir_groups = variation["dir_pattern_groups"]
            fn_groups = variation["fn_pattern_groups"]
            if dir_groups is not None:
                patterns = (
                    dir_groups if isinstance(dir_groups[0], tuple) else (dir_groups,)
                )
                for pattern, groups in zip(
                    _regexes(variation["dir_pattern"]), patterns, strict=True
                ):
                    assert re.compile(pattern).groups == len(groups)
            assert re.compile(variation["fn_pattern"]).groups == len(fn_groups)


def test_cada_documento_declara_diretorio_e_padrao() -> None:
    for dataset_id, cfg in meta.docs.items():
        assert cfg["dir_path"].startswith(meta.BASE_PATH), dataset_id
        assert re.compile(cfg["fn_pattern"])


@pytest.mark.parametrize("caminho", [cfg["dir_path"] for cfg in meta.docs.values()])
def test_documentos_sao_do_ftp_do_pdet(caminho: str) -> None:
    assert caminho.startswith(meta.BASE_PATH + "/")
