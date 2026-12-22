"""Testes da regra de renomeação do bruto do PDET."""

from __future__ import annotations

import pytest

from pdet_fetcher.renomeacoes import renomear


@pytest.mark.parametrize(
    ("antigo", "esperado"),
    [
        (
            "pdet/caged-2020-exc/2020/caged-2020-exc_202004@20260608.7z",
            "pdet/novo-caged-exc/2020/novo-caged-exc_202004@20260608.7z",
        ),
        (
            "pdet/caged-2020-for/2020/caged-2020-for_202002@20260608.7z",
            "pdet/novo-caged-for/2020/novo-caged-for_202002@20260608.7z",
        ),
        (
            "pdet/caged-2020-mov/2020/caged-2020-mov_202001@20220621.7z",
            "pdet/novo-caged-mov/2020/novo-caged-mov_202001@20220621.7z",
        ),
        (
            "pdet/caged-2020-mov/2025/caged-2020-mov_202501.zip",
            "pdet/novo-caged-mov/2025/novo-caged-mov_202501.zip",
        ),
    ],
)
def test_renomear_e_idempotente(antigo: str, esperado: str) -> None:
    assert renomear(antigo) == esperado
    assert renomear(esperado) is None


@pytest.mark.parametrize(
    "caminho",
    [
        "pdet/caged/2007/caged_200701@20170821.7z",
        "pdet/rais-vinculos/1985/rais-vinculos_1985-ac@20160707.7z",
        "pdet/_documentacao/caged-2020/Leia-me@20211130.txt",
        "outra/caged-2020-mov/2020/caged-2020-mov_202001@20220621.7z",
        "pdet/caged-2020-mov",
    ],
)
def test_caminhos_inalterados_retornam_none(caminho: str) -> None:
    assert renomear(caminho) is None


@pytest.mark.parametrize(
    "invalido",
    [
        "pdet/caged-2020-mov/caged-2020-mov_202001@20220621.7z",
        "pdet/caged-2020-mov/2020/extra/caged-2020-mov_202001@20220621.7z",
        "pdet/caged-2020-mov/2020/outro_202001@20220621.7z",
        "pdet/caged-2020-exc/2020/caged-2020-exc_202013@20260608.7z",
    ],
)
def test_caminho_invalido_levanta_erro(invalido: str) -> None:
    with pytest.raises(ValueError):
        renomear(invalido)
