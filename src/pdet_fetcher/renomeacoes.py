"""Regra de renomeação do bruto do PDET (``quantilica.renomeacoes``).

Renomeia os três datasets do Novo CAGED de ``caged-2020-*`` para ``novo-caged-*``:

- ``pdet/caged-2020-exc/<ano>/caged-2020-exc_<resto>`` ->
  ``pdet/novo-caged-exc/<ano>/novo-caged-exc_<resto>``;
- ``pdet/caged-2020-for/<ano>/caged-2020-for_<resto>`` ->
  ``pdet/novo-caged-for/<ano>/novo-caged-for_<resto>``;
- ``pdet/caged-2020-mov/<ano>/caged-2020-mov_<resto>`` ->
  ``pdet/novo-caged-mov/<ano>/novo-caged-mov_<resto>``.

Caminhos já renomeados, ``_documentacao/`` e demais pastas devolvem ``None``
(idempotente). Caminho fora do padrão sob ``caged-2020-{exc,for,mov}/`` levanta
``ValueError``.
"""

from __future__ import annotations

import re

SOURCE_ID = "pdet"

PASTAS: dict[str, str] = {
    "caged-2020-exc": "novo-caged-exc",
    "caged-2020-for": "novo-caged-for",
    "caged-2020-mov": "novo-caged-mov",
}
"""Pasta legada -> pasta nova."""

_ANO = re.compile(r"^(?:19|20)\d{2}$")
_CARIMBO = r"(?:@\d{8}(?:T\d{6})?)?"
_NOMES: dict[str, re.Pattern[str]] = {
    antigo: re.compile(
        rf"^{re.escape(antigo)}_(?P<token>(?:19|20)\d{{2}}(?:0[1-9]|1[0-2]))"
        rf"(?P<carimbo>{_CARIMBO})(?P<ext>\.(?:7z|zip))$",
        re.IGNORECASE,
    )
    for antigo in PASTAS
}


def renomear(caminho: str) -> str | None:
    """Caminho novo do arquivo do bruto do PDET, ou ``None`` se não muda.

    Args:
        caminho: ``original_path`` relativo à raiz do bruto, por exemplo
            ``pdet/caged-2020-mov/2020/caged-2020-mov_202001@20220621.7z``.

    Raises:
        ValueError: O arquivo está sob uma pasta ``caged-2020-*``, mas o nome
            ou a profundidade fogem do padrão conhecido.
    """
    partes = caminho.split("/")
    if len(partes) < 3 or partes[0] != SOURCE_ID:
        return None
    pasta = partes[1]
    nova = PASTAS.get(pasta)
    if nova is None:
        return None
    if len(partes) != 4 or not _ANO.match(partes[2]):
        raise ValueError(
            f"Caminho fora do padrão em {pasta}/: {'/'.join(partes[1:])!r}"
        )
    achado = _NOMES[pasta].match(partes[3])
    if achado is None:
        raise ValueError(
            f"Caminho fora do padrão em {pasta}/: {'/'.join(partes[1:])!r}"
        )
    return (
        f"{SOURCE_ID}/{nova}/{partes[2]}/"
        f"{nova}_{achado['token']}{achado['carimbo']}{achado['ext'].lower()}"
    )
