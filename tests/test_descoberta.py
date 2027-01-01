"""Falha de descoberta do FTP aparece no log, no ``sync`` e no ``check`` (sem rede)."""

from __future__ import annotations

import datetime as dt
import ftplib
import json
import logging
from pathlib import Path
from typing import Any

import pytest
from quantilica.cli import discovery, sdk
from quantilica.cli.sdk import CheckPlanItem, FetcherApp
from typer.testing import CliRunner

from pdet_fetcher import fetch, plugin

runner = CliRunner()

# O host de 0.30.1 em diante conta o item ``listing-error`` do plano como erro.
host_conta_listing_error = pytest.mark.skipif(
    not hasattr(sdk, "plan_listing_errors"),
    reason="quantilica-cli < 0.30.1 não conta o item listing-error no --from-plan",
)

_ROOT = "/pdet/microdados/NOVO CAGED"
_DOS_DIR = "11-28-26  10:00AM       <DIR>          2025"
_DOS_FILE = "11-28-26  10:00AM              1234 CAGEDMOV202501.7z"


class _FakeFtp:
    """FTP falso: ``LIST`` devolve as linhas dadas."""

    def __init__(self, lines: list[str]) -> None:
        self.lines = lines

    def cwd(self, directory: str) -> None:
        self.directory = directory

    def retrlines(self, cmd: str, callback: Any) -> None:
        for line in self.lines:
            callback(line)

    def quit(self) -> None:
        pass


@pytest.fixture(autouse=True)
def estado_limpo(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(fetch, "_list_files_cache", {})
    fetch._unrecognized.clear()
    plugin.fetcher.discovery.pending.clear()


def _lista_com(monkeypatch: pytest.MonkeyPatch, lines: list[str]) -> None:
    monkeypatch.setattr(fetch, "connect", lambda *a, **k: _FakeFtp(lines))


def _avisos(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]


# ---------------------------------------------------------------- list_files


def test_parse_list_line() -> None:
    f = fetch._parse_list_line(_DOS_FILE, "/d")
    assert f is not None
    assert f["name"] == "CAGEDMOV202501.7z" and f["size"] == 1234
    assert f["datetime"] == dt.datetime(2026, 11, 28, 10, 0)
    d = fetch._parse_list_line(_DOS_DIR, "/d")
    assert d is not None and d["size"] is None
    assert (
        fetch._parse_list_line("drwxr-xr-x 2 ftp ftp 4096 Nov 28 2026 x", "/d") is None
    )
    # data impossível: antes dava ValueError e derrubava a listagem
    assert fetch._parse_list_line("13-45-26  10:00AM  12 x.7z", "/d") is None


def test_linhas_fora_do_formato_avisam_contagem_e_exemplos(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _lista_com(monkeypatch, [_DOS_FILE, "linha estranha 1", "linha estranha 2", ""])
    with caplog.at_level(logging.WARNING):
        files = fetch.list_files("/d")
    assert [f["name"] for f in files] == ["CAGEDMOV202501.7z"]
    (msg,) = _avisos(caplog)
    assert "/d" in msg and "2 de 3" in msg
    assert "linha estranha 1" in msg and "linha estranha 2" in msg


def test_listagem_so_com_linhas_fora_do_formato_e_erro(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    unix = [
        "-rw-r--r-- 1 ftp ftp 1234 Nov 28 10:00 CAGEDMOV202501.7z",
        "drwxr-xr-x 2 ftp ftp 4096 Nov 28 10:00 2025",
    ]
    _lista_com(monkeypatch, unix)
    with pytest.raises(fetch.ListingError, match="nenhuma no formato esperado"):
        fetch.list_files("/d")
    assert "/d" not in fetch._list_files_cache  # a falha não é guardada


def test_diretorio_vazio_nao_e_erro_de_formato(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _lista_com(monkeypatch, [])
    assert fetch.list_files("/d") == []


# ------------------------------------------------------------- dataset vazio


def _entry(name: str, size: int | None, dir_path: str = _ROOT) -> dict:
    return {
        "id": name,
        "url": f"{dir_path}/{name}",
        "datetime": dt.datetime(2026, 10, 1, 12, 0),
        "size": size,
        "name": name,
        "extension": name.rsplit(".", 1)[-1] if "." in name else None,
        "full_path": f"{dir_path}/{name}",
    }


def _listagem(mov: str = "CAGEDMOV202501.7z", for_: str = "CAGEDFOR202501.7z"):
    return {
        _ROOT: [_entry("2025", None), _entry("leia-me.pdf", 100)],
        f"{_ROOT}/2025": [_entry("202501", None, f"{_ROOT}/2025")],
        f"{_ROOT}/2025/202501": [
            _entry("CAGEDEXC202501.7z", 1, f"{_ROOT}/2025/202501"),
            _entry(for_, 2, f"{_ROOT}/2025/202501"),
            _entry(mov, 3, f"{_ROOT}/2025/202501"),
        ],
    }


def _com_listagem(monkeypatch: pytest.MonkeyPatch, listing: dict) -> None:
    monkeypatch.setattr(fetch, "list_files", lambda directory: listing[directory])


def test_dataset_sem_nenhum_arquivo_reconhecido_e_erro(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _com_listagem(monkeypatch, _listagem(for_="CAGED_FOR_2025_01.7z"))
    with pytest.raises(fetch.ListingError, match="novo-caged-for"):
        fetch.list_dataset("novo-caged-for")
    assert len(fetch.list_dataset("novo-caged-mov")) == 1  # os outros seguem


def test_diretorios_de_data_que_mudaram_de_nome_e_erro(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    listing = _listagem()
    listing[_ROOT] = [_entry("ano-2025", None), _entry("leia-me.pdf", 100)]
    _com_listagem(monkeypatch, listing)
    with pytest.raises(fetch.ListingError, match="nenhum diretório de data"):
        fetch.list_dataset("novo-caged-mov")


def test_nome_novo_avisa_contagem_e_exemplos_sem_barulho_dos_conhecidos(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    listing = _listagem()
    listing[f"{_ROOT}/2025/202501"] += [
        _entry("CAGEDNOVO202501.7z", 4, f"{_ROOT}/2025/202501"),
        _entry("outro.zip", 5, f"{_ROOT}/2025/202501"),
        _entry("layout.xlsx", 6, f"{_ROOT}/2025/202501"),  # documentação: conhecido
    ]
    _com_listagem(monkeypatch, listing)
    # os três datasets leem o mesmo diretório; EXC/FOR/MOV de um não são "novos"
    for ds in ("novo-caged-exc", "novo-caged-for", "novo-caged-mov"):
        fetch.list_dataset(ds)
    with caplog.at_level(logging.WARNING):
        assert fetch.warn_unrecognized_names() == 2
    (msg,) = _avisos(caplog)
    assert f"{_ROOT}/2025/202501" in msg and "2 arquivo(s)" in msg
    assert "CAGEDNOVO202501.7z" in msg and "outro.zip" in msg
    assert "CAGEDMOV" not in msg and "layout.xlsx" not in msg
    assert fetch.warn_unrecognized_names() == 0  # limpou


def test_comunicado_html_real_nao_e_nome_novo(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    nome = "Comunicado - Microdados RAIS 2024  Ministério do Trabalho e Emprego.htm"
    listing = _listagem()
    listing[f"{_ROOT}/2025/202501"] += [
        _entry(nome, 7, f"{_ROOT}/2025/202501"),
        _entry("pagina.HTML", 8, f"{_ROOT}/2025/202501"),
    ]
    _com_listagem(monkeypatch, listing)
    for ds in ("novo-caged-exc", "novo-caged-for", "novo-caged-mov"):
        fetch.list_dataset(ds)
    with caplog.at_level(logging.WARNING):
        assert fetch.warn_unrecognized_names() == 0
    assert _avisos(caplog) == []


def test_listagem_normal_nao_avisa(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    _com_listagem(monkeypatch, _listagem())
    for ds in ("novo-caged-exc", "novo-caged-for", "novo-caged-mov"):
        fetch.list_dataset(ds)
    with caplog.at_level(logging.WARNING):
        assert fetch.warn_unrecognized_names() == 0
    assert _avisos(caplog) == []


# ------------------------------------------------------------- plugin: grupo


def test_falha_de_um_dataset_nao_derruba_os_outros(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _com_listagem(monkeypatch, _listagem(for_="CAGED_FOR_2025_01.7z"))
    entries, falhas = plugin.list_group("novo-caged")
    assert {e["dataset"] for e in entries if not e.get("is_doc")} == {
        "novo-caged-exc",
        "novo-caged-mov",
    }
    assert [f.item for f in falhas] == ["novo-caged-for"]
    assert falhas[0].error_class == "ListingError"
    # chamada direta: a falha não passa em silêncio
    with pytest.raises(fetch.ListingError, match="novo-caged-for"):
        plugin.pdet_list_datasets("novo-caged")


def test_recusa_do_servidor_e_falha_de_descoberta(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import ftplib

    listing = _listagem()

    def lista(directory: str) -> list[dict]:
        if directory == _ROOT:
            raise ftplib.error_perm("550 diretório inexistente")
        return listing[directory]

    monkeypatch.setattr(fetch, "list_files", lista)
    entries, falhas = plugin.list_group("novo-caged")
    assert entries == []
    assert {f.item for f in falhas} == {
        "novo-caged-exc",
        "novo-caged-for",
        "novo-caged-mov",
        "novo-caged-docs",
    }
    assert all(f.error_class == "error_perm" for f in falhas)


@pytest.fixture
def download_simulado(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    baixados: list[str] = []

    def baixa(self: Any, entry: dict, output_dir: Path, **kw: Any) -> Path:
        baixados.append(entry["id"])
        return output_dir / entry["id"]

    monkeypatch.setattr(FetcherApp, "download_entry", baixa)
    return baixados


def _sync(tmp_path: Path, *grupos: str):
    resumo = tmp_path / "resumo.json"
    res = runner.invoke(
        plugin.app,
        ["sync", *grupos, "-o", str(tmp_path / "bruto"), "--summary-json", str(resumo)],
    )
    return res, json.loads(resumo.read_text()) if resumo.exists() else None


def test_sync_sem_falha_sai_0(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, download_simulado: list[str]
) -> None:
    _com_listagem(monkeypatch, _listagem())
    res, resumo = _sync(tmp_path, "novo-caged")
    assert res.exit_code == 0, res.output
    assert resumo is not None and resumo["errors"] == []
    assert len(download_simulado) == 4  # 3 dados + leia-me.pdf


def test_sync_com_dataset_sem_arquivo_sai_3_com_o_erro(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, download_simulado: list[str]
) -> None:
    _com_listagem(monkeypatch, _listagem(for_="CAGED_FOR_2025_01.7z"))
    res, resumo = _sync(tmp_path, "novo-caged")
    assert res.exit_code == 3, res.output
    assert download_simulado  # exc, mov e a documentação baixaram
    assert resumo is not None
    (erro,) = resumo["errors"]
    assert erro["id"] == "descoberta:novo-caged-for"
    assert erro["message"].startswith("ListingError: ")


def test_sync_com_todos_os_datasets_falhando_sai_1(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, download_simulado: list[str]
) -> None:
    listing = _listagem()
    listing[_ROOT] = [_entry("ano-2025", None)]
    _com_listagem(monkeypatch, listing)
    res, resumo = _sync(tmp_path, "novo-caged")
    assert res.exit_code == 1, res.output
    assert resumo is not None
    assert {e["id"] for e in resumo["errors"]} >= {
        "descoberta:novo-caged-exc",
        "descoberta:novo-caged-for",
        "descoberta:novo-caged-mov",
    }


# ------------------------------------------------------------- plugin: check


def _check(tmp_path: Path, *grupos: str):
    plano = tmp_path / "plano.json"
    res = runner.invoke(
        plugin.app,
        ["check", *grupos, "-o", str(tmp_path / "bruto"), "--out", str(plano)],
    )
    return res, plano


def test_check_com_falha_sai_0_e_grava_o_item_no_plano(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _com_listagem(monkeypatch, _listagem(for_="CAGED_FOR_2025_01.7z"))
    res, plano = _check(tmp_path, "novo-caged")
    assert res.exit_code == 0, res.output
    itens = json.loads(plano.read_text())["items"]
    por_id = {i["id"]: i for i in itens}
    erro = por_id["listing-error:novo-caged:novo-caged-for"]
    assert erro["action"] == "skip-unavailable"
    assert erro["reason"] == "listing-error"
    assert erro["dataset"] == "novo-caged-for"
    assert erro["entry"]["error_class"] == "ListingError"
    assert "novo-caged-for" in erro["entry"]["error"]
    assert any(i["action"] == "download" for i in itens)  # plano dos demais
    assert plugin.fetcher.discovery.pending == {}


@host_conta_listing_error
def test_plano_e_sync_from_plan_saem_3_com_o_erro(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, download_simulado: list[str]
) -> None:
    _com_listagem(monkeypatch, _listagem(for_="CAGED_FOR_2025_01.7z"))
    res, plano = _check(tmp_path, "novo-caged")
    assert res.exit_code == 0
    resumo = tmp_path / "resumo.json"
    res = runner.invoke(
        plugin.app,
        [
            "sync",
            "--from-plan",
            str(plano),
            "-o",
            str(tmp_path / "bruto"),
            "--summary-json",
            str(resumo),
        ],
    )
    assert res.exit_code == 3, res.output
    assert download_simulado
    (erro,) = json.loads(resumo.read_text())["errors"]
    assert erro["id"] == "listing-error:novo-caged:novo-caged-for"
    assert erro["message"].startswith("ListingError: ")


def test_tolerancia_so_vale_dentro_do_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _com_listagem(monkeypatch, _listagem(for_="CAGED_FOR_2025_01.7z"))
    _check(tmp_path, "novo-caged")
    entradas = discovery.list_group(plugin.fetcher, "novo-caged", tolerant=False)
    assert all(e.get("type") != "listing-error" for e in entradas)


def test_check_entry_sentinela_e_serializavel(tmp_path: Path) -> None:
    falha = discovery.DiscoveryFailure(
        group="rais",
        item="rais-vinculos",
        url="ftp://x",
        error="causa",
        error_class="E",
        dataset="rais-vinculos",
    )
    sentinela = discovery.sentinel(falha)
    (item,) = plugin.fetcher.check_datasets([sentinela], tmp_path).items
    assert isinstance(item, CheckPlanItem)
    assert item.dataset == "rais-vinculos"
    assert (item.action, item.reason) == ("skip-unavailable", "listing-error")
    json.dumps(item.entry)


@pytest.mark.parametrize("comando", ["sync", "pipeline"])
@pytest.mark.parametrize("total", [False, True])
def test_dry_run_com_falha_de_descoberta_sai_1(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    download_simulado: list[str],
    comando: str,
    total: bool,
) -> None:
    listing = _listagem(for_="CAGED_FOR_2025_01.7z")
    if total:
        listing[_ROOT] = [_entry("ano-2025", None)]
    _com_listagem(monkeypatch, listing)
    resumo = tmp_path / "resumo.json"
    res = runner.invoke(
        plugin.app,
        [
            comando,
            "novo-caged",
            "-o",
            str(tmp_path / "bruto"),
            "--dry-run",
            "--summary-json",
            str(resumo),
        ],
    )
    assert res.exit_code == 1, res.output
    ids = {e["id"] for e in json.loads(resumo.read_text())["errors"]}
    assert "descoberta:novo-caged-for" in ids
    assert download_simulado == []


@pytest.mark.parametrize("total", [False, True])
def test_list_com_falha_de_descoberta_sai_0(
    monkeypatch: pytest.MonkeyPatch, total: bool
) -> None:
    """O ``list`` mostra o que conseguiu listar, sem levantar."""
    listing = _listagem(for_="CAGED_FOR_2025_01.7z")
    if total:
        listing = {}

    def lista(directory: str) -> list[dict]:
        if directory not in listing:
            raise ftplib.error_perm("550 diretório inexistente")
        return listing[directory]

    monkeypatch.setattr(fetch, "list_files", lista)
    res = runner.invoke(plugin.app, ["list"])
    assert res.exit_code == 0, res.output
    assert res.exception is None
