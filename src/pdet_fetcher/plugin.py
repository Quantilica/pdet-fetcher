# Copyright (c) 2026 Komesu, D.K.
# Licensed under the MIT License.

"""Typer plugin for quantilica-cli integration."""

from __future__ import annotations

import datetime as dt
import functools
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any

import typer
from quantilica.cli.sdk import CheckPlanItem, FetcherApp
from quantilica.cli.ui import get_console, setup_rich_logging
from quantilica.core.ftp import FtpClient
from quantilica.core.manifests import manifest_sidecar_path
from quantilica.core.registry import FetcherInfo
from quantilica.core.sync import FreshnessPolicy

from pdet_fetcher import (
    list_caged_2020_docs,
    list_caged_docs,
    list_rais_docs,
)
from pdet_fetcher.storage import (
    get_caged_2020_docs_filepath,
    get_caged_2020_filepath,
    get_caged_docs_filepath,
    get_caged_filepath,
    get_rais_docs_filepath,
    get_rais_filepath,
)

from . import logger
from .fetch import (
    FTP_HOST,
    GROUP_DATASETS,
    LISTING_FAILURES,
    ListingError,
    list_dataset,
    warn_unrecognized_names,
)

_DEFAULT_OUTPUT = Path("/data/pdet")
console = get_console()

GROUPS = {
    "caged": {"name": "CAGED Histórico (até 2019)"},
    "novo-caged": {"name": "Novo CAGED (a partir de 2020)"},
    "rais": {"name": "RAIS (Vínculos e Estabelecimentos)"},
}

ALIASES: dict[str, list[str]] = {
    "caged-2020": ["novo-caged"],
}


LISTING_ERROR_TYPE = "listing-error"
# Mesmo valor de ``quantilica.cli.sdk.LISTING_ERROR_REASON`` (host >= 0.30.1), que
# conta o item como erro no ``sync --from-plan``; definido aqui para não exigir
# o nome do host mais novo.
LISTING_ERROR_REASON = "listing-error"
# Verdadeiro só dentro do ``check`` (ver ``_tolerar_falha_de_descoberta``): lá cada
# dataset cuja descoberta falhou vira uma entrada sentinela, que o ``check_entry``
# devolve como ``skip-unavailable``/``listing-error``. No ``sync`` direto a falha
# vira o erro ``descoberta:<dataset>`` do ``download_datasets``.
_TOLERANT_LISTING = False

_DOCS_LISTERS = {
    "caged": list_caged_docs,
    "novo-caged": list_caged_2020_docs,
    "rais": list_rais_docs,
}


@dataclass(frozen=True)
class DiscoveryFailure:
    """Um dataset (ou a documentação dele) cuja listagem falhou."""

    group: str
    #: id do dataset (``caged-2020-for``) ou ``<grupo>-docs``.
    item: str
    url: str
    error: str
    error_class: str


def list_group(group: str) -> tuple[list[dict[str, Any]], list[DiscoveryFailure]]:
    """Lista os arquivos do grupo, dataset a dataset, e as falhas de descoberta.

    A falha de um dataset (diretório recusado, formato do LIST ou nomes que
    mudaram, queda de rede esgotada) não derruba os demais: vira um
    ``DiscoveryFailure``, registrado em ERROR com a causa.
    """
    entries: list[dict[str, Any]] = []
    failures: list[DiscoveryFailure] = []

    def attempt(item: str, lister: Any) -> None:
        try:
            entries.extend(lister())
        except LISTING_FAILURES as exc:
            logger.error(
                "grupo %s: listagem de %s falhou (%s: %s)",
                group,
                item,
                type(exc).__name__,
                exc,
            )
            failures.append(
                DiscoveryFailure(
                    group=group,
                    item=item,
                    url=f"ftp://{FTP_HOST}",
                    error=str(exc),
                    error_class=type(exc).__name__,
                )
            )

    for dataset in GROUP_DATASETS.get(group, ()):
        attempt(dataset, functools.partial(list_dataset, dataset))
    docs_lister = _DOCS_LISTERS.get(group)
    if docs_lister is not None:
        attempt(f"{group}-docs", lambda: list(docs_lister()))
    warn_unrecognized_names()
    return entries, failures


def pdet_list_datasets(group: str) -> list[dict[str, Any]]:
    """Lists datasets for a given group.

    Args:
        group (str): The name of the dataset group.

    Returns:
        list[dict[str, Any]]: A list of dictionaries with dataset information.

    Raises:
        fetch.ListingError: Algum dataset do grupo falhou na descoberta (o
            ``sync``/``check`` do plugin usam ``list_group`` e contam o erro).
    """
    entries, failures = list_group(group)
    if failures:
        raise ListingError(
            "; ".join(f"{f.item}: {f.error_class}: {f.error}" for f in failures)
        )
    return entries


def pdet_path_builder(
    output_dir: Path, entry: dict[str, Any], last_modified: dt.date | None
) -> Path:
    """Builds the file path for a dataset entry.

    Args:
        output_dir (Path): The base output directory.
        entry (dict[str, Any]): The dataset entry metadata.
        last_modified (dt.date | None): The last modified date of the entry.

    Returns:
        Path: The constructed file path.
    """
    # A base is the target dir
    dataset = entry.get("dataset")

    # Documentação é marcada na listagem (``is_doc``); o teste pela URL
    # fica como compatibilidade com entries antigas.
    is_doc = bool(entry.get("is_doc")) or "/_documentacao/" in entry.get("url", "")

    if dataset == "caged" or dataset == "caged-ajustes":
        if is_doc:
            return get_caged_docs_filepath(entry, output_dir)
        return get_caged_filepath(entry, output_dir)
    elif dataset is not None and dataset.startswith(("novo-caged", "caged-2020")):
        if is_doc:
            return get_caged_2020_docs_filepath(entry, output_dir)
        return get_caged_2020_filepath(entry, output_dir)
    elif dataset in ("rais-estabelecimentos", "rais-vinculos"):
        if is_doc:
            return get_rais_docs_filepath(entry, output_dir)
        return get_rais_filepath(entry, output_dir)

    # fallback
    return output_dir / (entry.get("id") or "unknown.bin")


def _sentinela(falha: DiscoveryFailure) -> dict[str, Any]:
    """Entrada sentinela de uma descoberta que falhou (vai ao plano do ``check``)."""
    return {
        "id": f"{LISTING_ERROR_TYPE}:{falha.group}:{falha.item}",
        "group": falha.item,
        "dataset": falha.item,
        "url": falha.url,
        "type": LISTING_ERROR_TYPE,
        "error": falha.error,
        "error_class": falha.error_class,
    }


class PdetApp(FetcherApp):
    """``FetcherApp`` do PDET.

    Faz a falha de descoberta (diretório do FTP recusado, formato do LIST ou nomes de
    arquivo que mudaram) aparecer: sem isso o dataset virava lista vazia e o ``sync``
    saía 0.

    - ``sync`` direto: soma ao resultado um erro ``descoberta:<dataset>`` por falha
      (saída 3 se algo baixou, 1 se nada baixou); os demais datasets seguem.
    - ``check``: cada falha vira um item ``skip-unavailable``/``listing-error`` do
      plano (o ``check`` sai 0 e grava o plano dos demais); o ``sync --from-plan``
      do host (``quantilica-cli`` 0.30.1) conta o item como erro.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        #: grupo -> falhas de descoberta vistas ao listar os grupos pedidos.
        self._falhas_descoberta: dict[str, list[DiscoveryFailure]] = {}
        self.list_datasets = self.listar_grupo

    def listar_grupo(self, group: str) -> list[dict[str, Any]]:
        """Lista o grupo e registra as falhas de descoberta dele."""
        entries, falhas = list_group(group)
        if not falhas:
            self._falhas_descoberta.pop(group, None)
        elif _TOLERANT_LISTING:
            entries = [*entries, *(_sentinela(f) for f in falhas)]
        else:
            self._falhas_descoberta[group] = falhas
        return entries

    def download_datasets(
        self,
        entries: list[dict[str, Any]],
        output_dir: Path,
        workers: int = 4,
        *,
        force: bool = False,
    ) -> tuple[int, int, list[tuple[str, str]]]:
        """Baixa as entradas e soma, aos erros, as falhas de descoberta pendentes."""
        pendentes, self._falhas_descoberta = self._falhas_descoberta, {}
        downloaded, total, errors = super().download_datasets(
            entries, output_dir, workers, force=force
        )
        erros = [
            (f"descoberta:{f.item}", f"{f.error_class}: {f.error}")
            for grupo in sorted(pendentes)
            for f in pendentes[grupo]
        ]
        return downloaded, total + len(erros), [*errors, *erros]


fetcher = PdetApp(
    name="pdet-fetcher",
    help="Microdados do PDET (CAGED, RAIS).",
    info=FetcherInfo(
        id="pdet",
        nome="MTE/PDET - CAGED e RAIS",
        orgao="Ministério do Trabalho e Emprego (MTE)",
        licenca=(
            "Sem licença declarada; dados públicos pela Lei 12.527/2011 (LAI) "
            "e Decreto 8.777/2016"
        ),
        homepage="http://pdet.mte.gov.br/microdados-rais-e-caged",
        cadencia="monthly",
        dominio="trabalho",
    ),
    groups_dict=GROUPS,
    aliases_dict=ALIASES,
    list_datasets=pdet_list_datasets,
    path_builder=pdet_path_builder,
    default_output=_DEFAULT_OUTPUT,
    client=FtpClient(FTP_HOST),
    freshness_policy=FreshnessPolicy.HEAD_OR_MANIFEST,
)

app = fetcher.app


def _entry_to_plan_dict(entry: dict[str, Any]) -> dict[str, Any]:
    """Return a JSON-serializable copy of a dataset entry.

    PDET entries carry ``datetime`` stamps from the FTP LIST parsing, which
    ``CheckPlan.to_json`` cannot serialize. They are converted to tagged
    dicts that :func:`_entry_from_plan_dict` restores.

    Args:
        entry (dict): The dataset entry produced by ``pdet_list_datasets``.

    Returns:
        dict[str, Any]: A JSON-serializable copy of the entry.
    """
    return _to_jsonable(entry)


def _to_jsonable(obj: Any) -> Any:
    """Recursively convert rich PDET values to JSON-safe structures.

    Args:
        obj (Any): Value to convert.

    Returns:
        Any: JSON-serializable representation of the value.
    """
    if isinstance(obj, dt.datetime):
        return {"__datetime__": True, "value": obj.isoformat()}
    if isinstance(obj, dt.date):
        return {"__date__": True, "value": obj.isoformat()}
    if isinstance(obj, dict):
        return {key: _to_jsonable(value) for key, value in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_to_jsonable(value) for value in obj]
    return obj


def _entry_from_plan_dict(data: dict[str, Any]) -> dict[str, Any]:
    """Restore a dataset entry deserialized from a check plan.

    Inverse of :func:`_entry_to_plan_dict`: tagged dicts become ``datetime``
    objects again so the entry works with the path builder and the download
    path.

    Args:
        data (dict[str, Any]): The entry payload stored in the plan.

    Returns:
        dict[str, Any]: The rehydrated dataset entry.
    """
    return _from_jsonable(data)


def _from_jsonable(obj: Any) -> Any:
    """Recursive counterpart of :func:`_to_jsonable`.

    Args:
        obj (Any): Value to restore.

    Returns:
        Any: Value with ``datetime`` objects rebuilt.
    """
    if isinstance(obj, dict):
        if obj.get("__datetime__"):
            return dt.datetime.fromisoformat(obj["value"])
        if obj.get("__date__"):
            return dt.date.fromisoformat(obj["value"])
        return {key: _from_jsonable(value) for key, value in obj.items()}
    if isinstance(obj, list):
        return [_from_jsonable(value) for value in obj]
    return obj


def _pdet_check_entry(entry: dict[str, Any], output_dir: Path) -> CheckPlanItem:
    """Build a freshness verdict for one PDET entry without downloading.

    The generic SDK probe uses HTTP ``HEAD``, which ``FtpClient`` does not
    implement, so freshness here uses the metadata already obtained from the
    FTP LIST (size and modification timestamp) plus an honest local
    heuristic: an entry whose stamped local file (or its ephemeral
    ``.manifest.json`` sidecar) already exists is ``skip-up-to-date``,
    otherwise ``download``. There is no per-file round-trip (no HEAD, no
    MDTM). The stored entry is serialized via :func:`_entry_to_plan_dict` so
    ``check --json`` round-trips through ``sync --from-plan``.

    Args:
        entry (dict): Dataset entry from ``pdet_list_datasets``.
        output_dir (Path): Destination directory used for path computation.

    Returns:
        CheckPlanItem: The freshness verdict for the entry.
    """
    dataset = str(
        entry.get("group") or entry.get("dataset") or entry.get("id") or "datasets"
    )
    eid = str(entry.get("id", "unknown"))
    if entry.get("type") == LISTING_ERROR_TYPE:
        # Sobrevive à reclassificação do plano (``skip-unavailable`` é mantido) e é
        # contado como erro pelo ``sync --from-plan`` do host.
        return CheckPlanItem(
            dataset=dataset,
            id=eid,
            url=str(entry.get("url", "")),
            partition=None,
            local_path="",
            remote_etag=None,
            remote_last_modified=None,
            remote_size=None,
            local_exists=False,
            action="skip-unavailable",
            reason=LISTING_ERROR_REASON,
            entry=dict(entry),
        )
    partition = entry.get("partition")
    try:
        local = pdet_path_builder(output_dir, entry, None)
    except Exception as exc:
        reason = f"path-error: {type(exc).__name__}: {exc}"
        logger.warning("Entrada %s sem caminho local (%s)", eid, reason)
        return CheckPlanItem(
            dataset=dataset,
            id=eid,
            url=str(entry.get("url", "")),
            partition=partition if isinstance(partition, str) else None,
            local_path="",
            remote_etag=None,
            remote_last_modified=None,
            remote_size=None,
            local_exists=False,
            action="download",
            reason=reason,
            entry=_entry_to_plan_dict(entry),
        )
    exists = local.exists() or manifest_sidecar_path(local).exists()
    modified = entry.get("datetime")
    size = entry.get("size")
    return CheckPlanItem(
        dataset=dataset,
        id=eid,
        url=str(entry.get("url", "")),
        partition=partition if isinstance(partition, str) else None,
        local_path=str(local),
        remote_etag=None,
        remote_last_modified=(
            modified.isoformat() if isinstance(modified, dt.datetime) else None
        ),
        remote_size=size if isinstance(size, int) else None,
        local_exists=exists,
        action="skip-up-to-date" if exists else "download",
        reason="local-exists" if exists else "not-present",
        entry=_entry_to_plan_dict(entry),
    )


fetcher.check_entry = _pdet_check_entry  # type: ignore[method-assign]
fetcher.entry_from_plan = _entry_from_plan_dict  # type: ignore[method-assign]


def _tolerar_falha_de_descoberta(callback: Any) -> Any:
    """Roda o ``check`` do host com a falha de descoberta tolerada.

    O ``check`` é a primeira etapa da coleta em modo de plano: se um dataset cujo
    diretório mudou de formato ou de nomes derrubasse o ``check``, não haveria plano
    e a coleta cairia no ``sync`` completo. Com a tolerância, a falha vira um item
    ``skip-unavailable``/``listing-error``; o plano dos demais datasets é gravado e
    o ``sync --from-plan`` conta a falha nos erros (saída 3 ou 1).
    """

    @functools.wraps(callback)
    def _wrapper(*args: Any, **kwargs: Any) -> Any:
        global _TOLERANT_LISTING
        anterior, _TOLERANT_LISTING = _TOLERANT_LISTING, True
        try:
            return callback(*args, **kwargs)
        finally:
            _TOLERANT_LISTING = anterior

    return _wrapper


for _info in fetcher.app.registered_commands:
    if _info.name == "check" and _info.callback is not None:
        _info.callback = _tolerar_falha_de_descoberta(_info.callback)

# Datasets reconhecidos pelo extrator de colunas.
_DATASETS = {
    "rais-estabelecimentos": {
        "glob_pattern": "rais-*.*",
        "has_uf": True,
        "encoding": "latin-1",
    },
    "rais-vinculos": {
        "glob_pattern": "rais-*.*",
        "has_uf": True,
        "encoding": "latin-1",
    },
    "caged": {
        "glob_pattern": "caged_*.*",
        "has_uf": False,
        "encoding": "latin-1",
    },
    "caged-ajustes": {
        "glob_pattern": "caged-ajustes_*.*",
        "has_uf": False,
        "encoding": "latin-1",
    },
    "novo-caged": {
        "glob_pattern": "novo-caged-*.*",
        "has_uf": False,
        "encoding": "utf-8",
    },
}


def convert(
    input_dir: Path,
    lake_dir: Path,
    *,
    dataset: list[str] | None = None,
    force: bool = False,
) -> Any:
    """Convert the raw microdata under ``input_dir`` into the lake at ``lake_dir``.

    The lake module needs the ``analysis`` extra, so it is imported on demand;
    a missing extra raises an ``ImportError`` with an actionable message,
    handled by the ``convert`` and ``pipeline`` commands.
    """
    try:
        from pdet_fetcher import lake
    except ImportError as exc:
        raise ImportError(
            "Conversão para o lake requer o extra 'analysis'. "
            "Instale com: quantilica install pdet --extra analysis"
        ) from exc

    return lake.converter.convert(input_dir, lake_dir, datasets=dataset, force=force)


fetcher.command_convert(convert)
fetcher.command_pipeline(convert)


@app.command("columns")
def cmd_columns(
    dataset: Annotated[
        str,
        typer.Argument(help=f"Dataset ({', '.join(_DATASETS.keys())})"),
    ],
    input: Annotated[
        Path,
        typer.Option("-i", "--input", help="Diretório de origem com arquivos brutos"),
    ],
    output: Annotated[
        Path,
        typer.Option("-o", "--output", help="Diretório para CSV de colunas"),
    ] = Path("."),
    verbose: Annotated[bool, typer.Option("--verbose", help="Logs detalhados")] = False,
) -> None:
    """Extrair nomes de colunas dos arquivos brutos.

    Args:
        dataset (str): The name of the dataset.
        input (Path): Diretório de origem com arquivos brutos.
        output (Path, optional): Diretório para CSV de colunas. Defaults to
            current directory.
        verbose (bool, optional): Exibir logs detalhados. Defaults to False.

    Raises:
        typer.Exit: If the dataset is unknown or required dependencies are missing.
    """
    setup_rich_logging(verbose, console=console)
    if dataset not in _DATASETS:
        console.print(f"[red]Dataset desconhecido:[/red] {dataset}")
        raise typer.Exit(1)

    try:
        from pdet_fetcher import extract_columns_for_dataset

        if extract_columns_for_dataset is None:
            raise ImportError
    except ImportError:
        console.print(
            "[red]Erro:[/red] columns requer extras de análise: "
            "quantilica install pdet --extra analysis"
        )
        raise typer.Exit(1) from None

    cfg = _DATASETS[dataset]
    output_file = output / f"{dataset}-columns.csv"
    extract_columns_for_dataset(
        input,
        cfg["glob_pattern"],
        output_file,
        encoding=cfg["encoding"],
        has_uf=cfg["has_uf"],
    )
    console.print(f"[green]✓[/green] Colunas salvas em [bold]{output_file}[/bold]")
