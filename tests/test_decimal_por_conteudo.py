"""Formato decimal pelo conteúdo das colunas numéricas, com guardas.

O separador de campo não diz o formato: o legado usa ";" com vírgula decimal e
ponto de milhar, os arquivos de 2026 usam "," com ponto decimal e o Novo CAGED
de 2023-08/09 usa ";" com ponto decimal ("2202.78").
"""

import csv
from pathlib import Path

import polars as pl
import pytest
from quantilica.core.exceptions import ParseError

from pdet_fetcher.constants import (
    BOOLEAN_COLUMNS,
    INTEGER_COLUMNS,
    NUMERIC_COLUMNS,
)
from pdet_fetcher.reader import (
    convert_columns_dtypes,
    read_caged,
    read_rais,
    resolve_caged_columns,
    resolve_rais_vinculos_columns,
)

HEADERS_FILE = Path(__file__).parent / "fixtures" / "pdet_headers.tsv"


def _convert(values: list[str], column="salario_mensal", **kwargs) -> list[float]:
    df = pl.DataFrame({column: values})
    return convert_columns_dtypes(df, decimal_separator="auto", **kwargs)[
        column
    ].to_list()


# ---------------------------------------------------------------------------
# convert_columns_dtypes(decimal_separator="auto")
# ---------------------------------------------------------------------------


def test_auto_ponto_decimal_do_novo_caged_2023():
    assert _convert(["2202.78", "1951", "19.51", "2760.3799"]) == [
        2202.78,
        1951.0,
        19.51,
        2760.3799,
    ]


def test_auto_ponto_decimal_com_tres_casas_misturado_a_outras():
    # No Novo CAGED de 2023 há linhas com 3 casas ("1234.567"); são decimais.
    assert _convert(["1234.567", "2202.78", "2760.3799"]) == [
        1234.567,
        2202.78,
        2760.3799,
    ]


def test_auto_horas_com_ponto_decimal():
    out = _convert(
        ["44", "37.5", "22.5"], column="quantidade_horas_semanais_contratadas"
    )
    assert out == [44.0, 37.5, 22.5]


def test_auto_legado_virgula_decimal_e_milhar_repetido():
    out = _convert(["1633,38", "1500", "1.234,56", "1.234.567,89", "44,00"])
    assert out == [1633.38, 1500.0, 1234.56, 1234567.89, 44.0]


def test_auto_valor_sem_parte_inteira():
    assert _convert([".00", "2956.01"]) == [0.0, 2956.01]
    assert _convert([",01", "1.234,56"]) == [0.01, 1234.56]


def test_auto_so_inteiros():
    assert _convert(["1951", "2000", None, " 37 "]) == [1951.0, 2000.0, None, 37.0]


def test_auto_sem_colunas_numericas_nao_mexe():
    df = pl.DataFrame({"idade": ["24", "1.234"], "sexo": ["1", "3"]})
    out = convert_columns_dtypes(df, decimal_separator="auto")
    assert out["idade"].to_list() == [24, 1234]


def test_auto_ambiguo_com_separador_de_campo_ponto_e_virgula_falha():
    with pytest.raises(ParseError, match="[Aa]mbiguous") as exc:
        _convert(["1.500", "2.000"], field_separator=";")
    assert "1.500" in str(exc.value)


def test_auto_ambiguo_sem_dica_de_separador_falha():
    with pytest.raises(ParseError, match="[Aa]mbiguous"):
        _convert(["1.500", "2.000"])


def test_auto_ambiguo_com_separador_de_campo_virgula_e_ponto_decimal():
    assert _convert(["1.500", "2.000"], field_separator=",") == [1.5, 2.0]


def test_auto_ambiguo_resolvido_por_milhar_repetido():
    assert _convert(["1.500", "2.000.000"], field_separator=";") == [1500.0, 2e6]


def test_auto_ambiguo_resolvido_por_outra_coluna_com_virgula():
    df = pl.DataFrame(
        {
            "salario_mensal": ["1.500", "2.000"],
            "valor_salario_fixo": ["10,50", "20,00"],
        }
    )
    out = convert_columns_dtypes(df, decimal_separator="auto", field_separator=";")
    assert out["salario_mensal"].to_list() == [1500.0, 2000.0]
    assert out["valor_salario_fixo"].to_list() == [10.5, 20.0]


def test_auto_zero_a_esquerda_com_tres_casas_nao_e_milhar():
    assert _convert(["0.500", "0.250"], field_separator=";") == [0.5, 0.25]


def test_auto_misto_virgula_e_ponto_falha():
    with pytest.raises(ParseError, match="mixed or unknown") as exc:
        _convert(["1633,38", "2202.78"])
    assert "salario_mensal" in str(exc.value)
    assert "2202.78" in str(exc.value)


def test_auto_misto_em_colunas_diferentes_falha():
    df = pl.DataFrame(
        {"salario_mensal": ["1633,38"], "valor_salario_fixo": ["1633.38"]}
    )
    with pytest.raises(ParseError, match="valor_salario_fixo"):
        convert_columns_dtypes(df, decimal_separator="auto")


def test_auto_misto_ponto_decimal_e_milhar_repetido_falha():
    with pytest.raises(ParseError, match="mixed or unknown"):
        _convert(["2202.78", "1.234.567"])


def test_auto_virgula_em_valor_de_arquivo_com_ponto_decimal_falha():
    with pytest.raises(ParseError, match="mixed or unknown"):
        _convert(["2202.78", "1,5"])


def test_auto_milhar_malformado_falha():
    with pytest.raises(ParseError, match="mixed or unknown"):
        _convert(["1.23,45", "10,00"])


def test_auto_coluna_inteira_com_ponto_nao_milhar_falha_no_modo_virgula():
    df = pl.DataFrame({"salario_mensal": ["10,00"], "idade": ["12.5"]})
    with pytest.raises(ParseError, match="idade"):
        convert_columns_dtypes(df, decimal_separator="auto")


def test_auto_coluna_inteira_com_milhar_repetido():
    df = pl.DataFrame({"salario_mensal": ["10,00"], "idade": ["1.234.567"]})
    out = convert_columns_dtypes(df, decimal_separator="auto")
    assert out["idade"].to_list() == [1234567]


def test_auto_exemplos_limitados_a_cinco():
    values = ["1633,38"] + [f"{i}.5" for i in range(20)]
    with pytest.raises(ParseError) as exc:
        _convert(values)
    assert str(exc.value).count(".5") == 5


# ---------------------------------------------------------------------------
# Modos explícitos: comportamento anterior, mais milhar repetido e a guarda
# ---------------------------------------------------------------------------


def test_explicito_virgula_milhar_repetido():
    df = pl.DataFrame({"salario_mensal": ["1.234.567,89"], "idade": ["1.234.567"]})
    out = convert_columns_dtypes(df, decimal_separator=",")
    assert out["salario_mensal"].to_list() == [1234567.89]
    assert out["idade"].to_list() == [1234567]


def test_explicito_virgula_nao_apaga_ponto_decimal_calado():
    with pytest.raises(ParseError, match="salario_mensal"):
        convert_columns_dtypes(
            pl.DataFrame({"salario_mensal": ["2202.78"]}), decimal_separator=","
        )


def test_explicito_ponto_continua_lendo_ponto_decimal():
    out = convert_columns_dtypes(
        pl.DataFrame({"salario_mensal": ["2202.78", "1.500"]}), decimal_separator="."
    )
    assert out["salario_mensal"].to_list() == [2202.78, 1.5]


def test_explicito_ponto_recusa_virgula():
    with pytest.raises(ParseError):
        convert_columns_dtypes(
            pl.DataFrame({"salario_mensal": ["1633,38"]}), decimal_separator="."
        )


def test_separador_nao_suportado_continua_falhando():
    with pytest.raises(ValueError, match="decimal separator"):
        convert_columns_dtypes(pl.DataFrame({"a": ["1"]}), decimal_separator="x")


# ---------------------------------------------------------------------------
# read_caged / read_rais ponta a ponta, com o cabeçalho real de cada layout
# ---------------------------------------------------------------------------


def _novo_caged_header() -> list[str]:
    with open(HEADERS_FILE, encoding="utf-8", newline="") as f:
        for row in csv.reader(f, delimiter="\t"):
            if row and row[0] == "caged-2020-mov" and row[2] == "202608":
                return next(csv.reader([row[3]], delimiter=";"))
    raise AssertionError("cabeçalho do caged-2020-mov não encontrado")


def _cell(name: str, numeric: dict[str, str]) -> str:
    if name in numeric:
        return numeric[name]
    if name in BOOLEAN_COLUMNS:
        return "0"
    if name in INTEGER_COLUMNS:
        return "1"
    return "X"


def _write_novo_caged(
    path: Path, numbers: list[tuple[str, str, str]], separator: str
) -> None:
    """Escreve um Novo CAGED sintético: (salário, salário fixo, horas) por linha."""
    header = _novo_caged_header()
    names = resolve_caged_columns(header, "caged-2020-mov")
    lines = [separator.join(header)]
    for salary, fixed, hours in numbers:
        numeric = {
            "salario_mensal": salary,
            "valor_salario_fixo": fixed,
            "quantidade_horas_semanais_contratadas": hours,
        }
        lines.append(separator.join(_cell(n, numeric) for n in names))
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def test_read_caged_2023_ponto_decimal_com_ponto_e_virgula(tmp_path):
    path = tmp_path / "CAGEDMOV202308.txt"
    _write_novo_caged(
        path,
        [
            ("2202.78", "2202.78", "37.5"),
            ("1951", "1951", "44"),
            ("1234.567", "19.51", "22.5"),
            ("2760.3799", "", "44"),
        ],
        ";",
    )
    df = read_caged(path, date=202308, dataset="caged-2020-mov")
    assert df["salario_mensal"].to_list() == [2202.78, 1951.0, 1234.567, 2760.3799]
    assert df["valor_salario_fixo"].to_list() == [2202.78, 1951.0, 19.51, None]
    assert df["quantidade_horas_semanais_contratadas"].to_list() == [
        37.5,
        44.0,
        22.5,
        44.0,
    ]


def test_read_caged_legado_virgula_decimal(tmp_path):
    path = tmp_path / "CAGEDMOV202307.txt"
    _write_novo_caged(
        path,
        [("1633,38", "1633,38", "44,00"), ("1500", "1500", "40,5")],
        ";",
    )
    df = read_caged(path, date=202307, dataset="caged-2020-mov")
    assert df["salario_mensal"].to_list() == [1633.38, 1500.0]
    assert df["quantidade_horas_semanais_contratadas"].to_list() == [44.0, 40.5]


def test_read_caged_2026_virgula_de_campo_ponto_decimal(tmp_path):
    path = tmp_path / "CAGEDMOV202608.txt"
    _write_novo_caged(path, [("1.500", "1.500", "44"), ("2.000", "2.000", "40")], ",")
    df = read_caged(path, date=202608, dataset="caged-2020-mov")
    assert df["salario_mensal"].to_list() == [1.5, 2.0]


def test_read_caged_ambiguo_com_ponto_e_virgula_falha(tmp_path):
    path = tmp_path / "CAGEDMOV202308.txt"
    _write_novo_caged(path, [("1.500", "1.500", "44"), ("2.000", "2.000", "40")], ";")
    with pytest.raises(ParseError, match="[Aa]mbiguous"):
        read_caged(path, date=202308, dataset="caged-2020-mov")


def test_read_caged_misto_falha(tmp_path):
    path = tmp_path / "CAGEDMOV202308.txt"
    _write_novo_caged(
        path, [("1633,38", "1633,38", "44"), ("2202.78", "2202.78", "44")], ";"
    )
    with pytest.raises(ParseError, match="mixed or unknown"):
        read_caged(path, date=202308, dataset="caged-2020-mov")


def test_read_rais_vinculos_legada_com_milhar(tmp_path):
    header = [
        "Vl Remun Dezembro Nom",
        "Vl Remun Média Nom",
        "Idade",
        "Tempo Emprego",
    ]
    columns = resolve_rais_vinculos_columns(header)
    assert "valor_remuneracao_dezembro" in columns
    path = tmp_path / "RAIS_VINC_PUB_SP.txt"
    path.write_text(
        ";".join(header) + "\n"
        "1.234.567,89;1.437,25;024;39,7\n"
        "0000001437,25;1437,25;37;4,1\n",
        encoding="latin-1",
    )
    df = read_rais(path, year=2010, dataset="vinculos")
    assert df["valor_remuneracao_dezembro"].to_list() == [1234567.89, 1437.25]
    assert df["valor_remuneracao_media"].to_list() == [1437.25, 1437.25]
    assert df["idade"].to_list() == [24, 37]


def test_read_rais_vinculos_2026_ponto_decimal(tmp_path):
    header = [
        "Vl Remun Dezembro Nom",
        "Vl Remun Média Nom",
        "Idade",
        "Tempo Emprego",
    ]
    path = tmp_path / "RAIS_VINC_PUB_SP.txt"
    path.write_text(
        ",".join(header) + "\n2956.01,1.500,24,39.7\n.00,2.000,37,4.1\n",
        encoding="latin-1",
    )
    df = read_rais(path, year=2026, dataset="vinculos")
    assert df["valor_remuneracao_dezembro"].to_list() == [2956.01, 0.0]
    assert df["valor_remuneracao_media"].to_list() == [1.5, 2.0]
    assert df["tempo_emprego"].to_list() == [39.7, 4.1]


def test_colunas_numericas_cobertas():
    # As colunas citadas nos testes existem de fato nas constantes.
    assert {
        "salario_mensal",
        "valor_salario_fixo",
        "quantidade_horas_semanais_contratadas",
    } <= set(NUMERIC_COLUMNS)
