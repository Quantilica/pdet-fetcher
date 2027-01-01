"""API obsoleta: avisa quando usada, não quando importada."""

from __future__ import annotations

import subprocess
import sys
import warnings

import pytest

pytest.importorskip("polars")

from pdet_fetcher import wrangling  # noqa: E402


def _avisa_aqui(nome, uso):
    with warnings.catch_warnings(record=True) as avisos:
        warnings.simplefilter("always")
        resultado = uso()
    (aviso,) = [a for a in avisos if a.category is DeprecationWarning]
    assert nome in str(aviso.message)
    assert "MAJOR" in str(aviso.message)
    # stacklevel certo: o aviso aponta para quem usou o nome.
    assert aviso.filename == __file__
    return resultado


def test_convert_rais_avisa(tmp_path):
    for nome in ("rais-vinculos", "rais-estabelecimentos"):
        (tmp_path / nome).mkdir()
    _avisa_aqui("convert_rais", lambda: wrangling.convert_rais(tmp_path, tmp_path))


def test_convert_caged_avisa(tmp_path):
    _avisa_aqui("convert_caged", lambda: wrangling.convert_caged(tmp_path, tmp_path))


def test_importar_nao_avisa():
    codigo = "import pdet_fetcher, pdet_fetcher.wrangling"
    subprocess.run(
        [sys.executable, "-W", "error::DeprecationWarning", "-c", codigo], check=True
    )
