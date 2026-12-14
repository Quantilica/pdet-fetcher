# pdet-fetcher: Microdados de emprego e trabalho da PDET

![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg?style=flat-square) ![Python](https://img.shields.io/badge/python-3.12+-blue.svg?style=flat-square)

> Ferramenta para coletar, processar e analisar microdados de emprego e trabalho do Brasil diretamente da **PDET** (Plataforma de Disseminação de Estatísticas do Trabalho).

**Para a documentação completa, consulte [https://docs.quantilica.com](https://docs.quantilica.com).**

Acesse dados do **RAIS** e **CAGED** de forma programática, com conversão automática de tipos, tratamento de anomalias e exportação para formatos modernos como Parquet.

---

## O que é a PDET?

A **PDET** é a plataforma oficial do Ministério do Trabalho e Previdência Social (MTPS) que disponibiliza os microdados de trabalho do Brasil. Ela mantém as bases:

- **RAIS** (Relação Anual de Informações Sociais): Dados de todos os vínculos de emprego formal registrados anualmente
- **CAGED** (Cadastro Geral de Empregados e Desempregados): Movimentações mensais de emprego (admissões, demissões, etc.)

Esses microdados são essenciais para análises de mercado de trabalho, pesquisa acadêmica e inteligência de negócios.

---

## Por que usar `pdet-fetcher`?

### Desafios com os dados brutos

Os microdados da PDET vêm em formatos legados (7z, ZIP) com características específicas:

- Colunas com tipos de dados mal definidos (números com espaços e pontos)
- Arquivos CSV "ragged" com número inconsistente de colunas
- Codificações de caracteres variáveis
- Nomes e estruturas de colunas diferentes por ano e dataset

### O que essa ferramenta oferece

**Acesso direto via FTP**: Conecta automaticamente ao servidor da PDET e baixa todos os arquivos  
**Leitura inteligente**: Detecta formato, codificação e estrutura automaticamente  
**Conversão de tipos**: Transforma strings em números, booleanos e categóricas  
**Correção de dados**: Fixa CSVs ragged, trata valores faltantes  
**Performance**: Usa [Polars](https://pola.rs/) para processamento rápido  
**Base leve**: Apenas `quantilica-core` na instalação padrão, com `polars` e `quantilica-analytics` opcionais no extra `analysis`

---

## Instalação

Pela CLI unificada (recomendado):

```bash
quantilica install pdet
# com o extra de análise (conversão para o lake Parquet):
quantilica install pdet --extra analysis
```

Como biblioteca num projeto, a partir do índice próprio (este pacote não é publicado no PyPI):

```bash
uv add pdet-fetcher --index https://index.quantilica.com/simple/
# com o extra de análise:
uv add 'pdet-fetcher[analysis]' --index https://index.quantilica.com/simple/
```

**Requisitos**: Python 3.12+ e `7z` no PATH (usado pela conversão para extrair os arquivos `.7z` baixados).

Os microdados da PDET vêm em `.7z`, e a extração usa o programa de sistema `7z` (ou `7zz`/`7za`), que precisa estar no PATH. Sem ele, a conversão falha ao abrir o arquivo. Instalação:

```bash
sudo dnf install 7zip            # Fedora (7zz/7z)  # hygiene-ok
sudo apt-get install 7zip        # Debian/Ubuntu recentes (ou p7zip-full nas antigas)
winget install 7zip.7zip         # Windows (adicione a pasta do 7-Zip ao PATH)
```

---

## CLI

O pacote instala o comando `pdet-fetcher` (também acessível via `python -m pdet_fetcher`) com seis subcomandos:

```text
pdet-fetcher <subcommand> [args]

Subcommands:
  sync     [GROUPS...] [-o DIR] [--workers N] [--dry-run] [--from-plan FILE] [--force] [--summary-json FILE]
                                    Sincroniza RAIS e CAGED (dados + docs). Sem
                                    GROUPS, baixa rais, caged e caged-2020.
                                    Padrão de -o: /data/pdet.
  check    [GROUPS...] [-o DIR] [--workers N] [--json] [--out FILE]
                                    Compara remoto vs. local e gera plano de download
  list     [--verbose]              Lista todas as entradas disponíveis no catálogo remoto do FTP
  convert  [-i DATA_DIR] [--lake DIR] [--dataset NOME]... [--force]
                                    Converte os arquivos baixados para o lake Parquet
                                    (padrão de -i: /data/pdet; --lake: QUANTILICA_LAKE_DIR)
  columns  DATASET -i DATA_DIR [-o OUT_DIR]
                                    Extrai os nomes de colunas de cada arquivo
  pipeline [GROUPS...] [-o DIR] [--lake DIR] [--workers N] [--dry-run] [--summary-json FILE]
                                    Pipeline completo: sync -> convert
```

`GROUPS` em `sync`, `check` e `pipeline` aceita: `rais`, `caged`, `caged-2020` (use `check` para verificar o que ainda falta baixar). `DATASET` em `columns` aceita: `rais-vinculos`, `rais-estabelecimentos`, `caged`, `caged-ajustes`, `caged-2020`.

### Falha de descoberta

O catálogo vem da listagem do FTP. Mudança de formato da listagem ou de nome de arquivo deixaria um dataset vazio, e isso é falha, não ausência de dados:

- Linhas do `LIST` fora do formato esperado e nomes de arquivo que nenhum padrão conhecido reconhece (nem de dados, nem de documentação) saem em WARNING, com a contagem e até cinco exemplos.
- Dataset que fica sem nenhum arquivo reconhecido, diretórios de data que mudaram de nome, listagem em que nenhuma linha tem o formato esperado ou diretório recusado pelo servidor são falhas de descoberta do dataset. No `sync` direto, cada uma é um erro `descoberta:<dataset>` (saída 3 se algo baixou, 1 se nada baixou), e os demais datasets seguem. No `check`, a falha vira um item `skip-unavailable` com motivo `listing-error` no plano (o `check` sai 0); o `sync --from-plan` do host (`quantilica-cli` 0.30.1 ou mais novo) conta o item como erro.

---

## Converter para o lake Parquet

`convert` lê os arquivos baixados (`.7z` ou `.zip`) e grava um lake de Parquet particionado no estilo Hive, que DuckDB, Polars, PyArrow e Spark leem sem código adicional. Requer o extra `analysis`; sem ele, o comando sai com código 1 e mostra como instalar.

```bash
# converte tudo o que está em ./dados para o lake em ./lake
pdet-fetcher convert -i ./dados --lake ./lake

# só alguns datasets, ignorando o que já foi convertido
pdet-fetcher convert -i ./dados --lake ./lake --dataset caged --dataset rais-vinculos

# baixa e converte de uma vez
pdet-fetcher pipeline rais -o ./dados --lake ./lake
```

Sem `--lake`, o destino é a variável de ambiente `QUANTILICA_LAKE_DIR`. `-o/--output` é aceito como sinônimo de `--lake`, e `--parquet-dir` no `pipeline`.

### Layout

```text
<lake>/pdet/<dataset>/
  _dataset.json                              # descritor: partições, tipos e versão do conversor
  ano=2025/regiao=sul/rais-vinculos_2025-sul.parquet
  ano=2024/regiao=__HIVE_DEFAULT_PARTITION__/rais-vinculos_2024.parquet
  ano=2019/mes=01/caged_201901.parquet
```

| Dataset | Partições | Origem da partição |
|---|---|---|
| `rais-vinculos` | `ano`, `regiao` | nome do arquivo (`rais-vinculos_2025-sul`); sem região, `__HIVE_DEFAULT_PARTITION__` |
| `rais-estabelecimentos` | `ano` | nome do arquivo (`rais-estabelecimentos_2024`) |
| `caged`, `caged-ajustes`, `caged-2020-mov`, `caged-2020-for`, `caged-2020-exc` | `ano`, `mes` | nome do arquivo ou pasta (`caged_201901`, `2020/202001/...`); arquivos anuais ficam em `mes=__HIVE_DEFAULT_PARTITION__` |

- A partição vem do nome do arquivo, nunca das linhas, e não é gravada dentro do Parquet. Os tipos (`ano` inteiro, demais textos) ficam em `_dataset.json`.
- As colunas são gravadas como texto, com nomes normalizados (minúsculas, sem acento). Nas republicações de 2026 da RAIS, o sufixo `- Código` dos cabeçalhos é removido (`municipio_codigo` vira `municipio`), para que os anos tenham os mesmos nomes.
- Cada Parquet leva a origem nos metadados (`quantilica.*`, incluindo o `sha256` do arquivo baixado).
- **Idempotência**: um arquivo cujo `sha256` já está no lake é pulado; `--force` reconverte. Quando o PDET republica um arquivo (mesmo nome, outra data `@AAAAMMDD`), só a versão mais recente é convertida e ela substitui o Parquet anterior, sem acumular arquivos.
- Arquivos que não são dados (uma página HTML de erro salva como CSV, um arquivo corrompido) são recusados e listados no relatório final; os demais seguem, e o comando sai com código 1.
- O Novo CAGED é lido como UTF-8; os demais datasets, como latin-1. A RAIS é lida com `;` e, se o cabeçalho não bater, com `,` (formato de 2026).

> **Mudança de versão 0.8.0**: `convert` deixou de gravar um `.parquet` por ano ao lado dos brutos e passou a gravar o lake acima, com as opções `-i/--input`, `--lake`, `--dataset` e `--force`. Não há modo de layout antigo; reconverta os arquivos baixados.

Em Python:

```python
from pathlib import Path
from pdet_fetcher.lake import converter

result = converter.convert(Path("./dados"), Path("./lake"), datasets=["caged"])
print(result.converted, result.skipped, result.errors)
```

Para consultar o resultado:

```python
import duckdb

duckdb.sql("""
    SELECT ano, mes, count(*) AS movimentacoes
    FROM read_parquet('./lake/pdet/caged-2020-mov/**/*.parquet',
                      hive_partitioning = true, hive_types = {'ano': BIGINT, 'mes': VARCHAR})
    GROUP BY ALL ORDER BY ALL
""").show()
```

---

## Uso Rápido

### Baixar todos os microdados

```bash
pdet-fetcher sync -o ./dados
```

Listando os catálogos remotos em Python (para baixar em paralelo com controle de manifesto e retomada, use `quantilica pdet sync` / `pdet-fetcher sync` ou `FtpClient` de `quantilica.core.ftp`):

```python
from pdet_fetcher import (
    list_caged,
    list_caged_2020,
    list_caged_2020_docs,
    list_caged_docs,
    list_rais,
    list_rais_docs,
)

rais_entries = list(list_rais())
rais_docs = list(list_rais_docs())
caged_entries = list(list_caged())
caged_docs = list(list_caged_docs())
novo_caged_entries = list(list_caged_2020())
novo_caged_docs = list(list_caged_2020_docs())
```

### Ler dados RAIS

```python
from pathlib import Path
import polars as pl
from pdet_fetcher.reader import read_rais

# Ler vínculos de emprego (ano 2023)
df = read_rais(
    filepath=Path("dados/rais_2023_vinculos.csv"), year=2023, dataset="vinculos"
)

print(df.schema)
print(df.head())

# Explorar: Qual é o setor com mais empregados?
top_setores = (
    df.group_by("cnae_2_subclasse")
    .agg(pl.len().alias("n_vinculos"))
    .sort("n_vinculos", descending=True)
    .head(10)
)

print(top_setores)
```

### Ler dados CAGED (clássico ou 2020+)

`read_caged` lê todas as variantes através do parâmetro `dataset`
(`caged`, `caged-ajustes`, `caged-2020-mov`, `caged-2020-for`, `caged-2020-exc`):

```python
from pathlib import Path
import polars as pl
from pdet_fetcher.reader import read_caged

# CAGED clássico (até 2019)
df_caged = read_caged(
    Path("dados/caged_201812.csv"),
    date=201812,
    dataset="caged",
)

# Novo CAGED — movimentações de janeiro/2024
df_mov = read_caged(
    Path("dados/cagedmov_202401.csv"),
    date=202401,
    dataset="caged-2020-mov",
)

# Analisar: saldo de emprego por UF
saldo = (
    df_mov.group_by("id_uf")
    .agg(pl.col("saldo_movimento").sum().alias("saldo"))
    .sort("saldo", descending=True)
)

print(saldo)
```

### Processar em lote

```python
from pathlib import Path
from pdet_fetcher.reader import read_rais
import polars as pl

# Ler múltiplos anos de RAIS
anos = [2020, 2021, 2022, 2023]
dfs = []

for ano in anos:
    df = read_rais(
        filepath=Path(f"dados/rais_{ano}_vinculos.csv"), year=ano, dataset="vinculos"
    ).with_columns(ano=pl.lit(ano))
    dfs.append(df)

# Concatenar e analisar série temporal
df_completo = pl.concat(dfs)

evolucao = (
    df_completo.group_by("ano")
    .agg(total_vinculos=pl.len())
    .sort("ano")
)

print(evolucao)
```

---

## Dados Disponíveis

### RAIS (Relação Anual de Informações Sociais)

**O que é**: Base de referência com todos os vínculos de emprego formal do Brasil, declarados anualmente pelos empregadores.

**Frequência**: Anual (dezembro de cada ano)

**Datasets**:

- **Vínculos**: Informações sobre cada relação de emprego (salário, ocupação, setor, etc.)
- **Estabelecimentos**: Dados das empresas/órgãos (CNPJ, endereço, setor econômico)

**Períodos**: 1985 até o presente

**Casos de uso**:

- Análise de renda por região, setor e ocupação
- Estudos de empregabilidade
- Pesquisa sobre desigualdade de gênero/raça no trabalho formal
- Análise de dinâmica de empresas

---

### CAGED (Cadastro Geral de Empregados e Desempregados)

**O que é**: Registro de fluxo mensal de emprego, com informações sobre admissões e demissões declaradas pelos empregadores.

**Frequência**: Mensal

**Datasets** (versão clássica, até dezembro/2019):

- **Ajustes**: Correções de dados fora do prazo
- **Movimentações**: Admissões, demissões e outras movimentações

**Períodos**: 2007-01 a 2019-12 (`caged`) e 2002 a 2019-12 (`caged-ajustes`)

**Caso de uso**:
- Indicadores conjunturais de emprego (saldo de vagas)
- Análise de flutuações cíclicas do mercado de trabalho
- Monitoramento em tempo real da economia

---

### CAGED 2020 (Novo CAGED)

**O que é**: Nova versão do CAGED com estrutura de dados modernizada, implementada a partir de janeiro/2020.

**Frequência**: Mensal

**Datasets**:

- **Movimentações**: Admissões, demissões, movimentações declaradas dentro do prazo
- **Fora do Prazo**: Movimentações declaradas depois do período de referência
- **Exclusões**: Cancelamento de movimentações (correções feitas retroativamente)

**Períodos**: Janeiro de 2020 até o presente

**Melhorias em relação ao CAGED clássico**:

- Estrutura de dados mais consistente
- Melhor tratamento de correções (exclusões separadas)
- Informações mais detalhadas sobre ocupações

**Caso de uso**:

- Mesmas análises conjunturais da versão anterior
- Análises mais granulares com a nova estrutura

---

## Arquitetura

```
src/pdet_fetcher/
├── __init__.py        # Re-exports da API pública
├── cli.py             # Wrapper standalone para plugin.app (sync / check / list / convert / columns / pipeline)
├── __main__.py        # Entry point para `python -m pdet_fetcher`
├── plugin.py          # Plugin Typer para quantilica-cli
├── fetch.py           # Conexão FTP e listagem
├── reader.py          # Leitura e tipagem dos CSVs
├── wrangling.py       # convert_rais, convert_caged, extract_columns_for_dataset
├── lake.py            # converter para o lake Parquet (convert / pipeline)
├── storage.py         # Convenções de caminhos no destino
├── constants.py       # Schemas de colunas, NA values, ragged files
└── meta.py            # Metadados (caminhos no FTP, padrões de filename)
```

### Fluxo de dados

```
FTP (ftp.mtps.gov.br)
    ↓  quantilica pdet sync / FtpClient
arquivos compactados (.7z, .zip)
    ↓  convert_* (chama 7z para extrair)
CSVs (latin-1 ou utf-8, separador detectado)
    ↓  read_rais / read_caged
DataFrame Polars com tipos corretos
    ↓  write_parquet
Parquet

arquivos compactados (.7z, .zip)
    ↓  convert (lake.py: DuckDB em streaming, latin-1 ou utf-8)
lake Parquet particionado (ano=/mes=/regiao=)
```

---

## API pública

Todas estas funções são importáveis diretamente de `pdet_fetcher` (downloads são executados pela CLI `quantilica pdet sync` / `FetcherApp`):

| Função | Descrição |
|---|---|
| `connect()` | Conecta ao FTP da PDET (`ftp.mtps.gov.br`). |
| `list_rais()` / `list_rais_docs()` | Lista arquivos RAIS / docs. |
| `list_caged()` / `list_caged_docs()` | Lista CAGED clássico / docs. |
| `list_caged_2020()` / `list_caged_2020_docs()` | Lista Novo CAGED / docs. |
| `convert_rais(data_dir, dest_dir)` | Descompacta e grava RAIS em Parquet. |
| `convert_caged(data_dir, dest_dir)` | Descompacta e grava CAGED em Parquet. |
| `extract_columns_for_dataset(...)` | Extrai os nomes de coluna de cada arquivo do dataset. |

Conversão para o lake Hive em `pdet_fetcher.lake` (`from pdet_fetcher.lake import converter`):

- `converter.convert(input_dir, lake_dir, *, datasets=None, force=False)` — Converte os arquivos baixados para o lake Parquet e devolve `ConvertResult` (`converted`, `skipped` e `errors`). Note que `datasets` e `force` são argumentos apenas nomeados (*keyword-only*).

Funções de leitura de baixo nível em `pdet_fetcher.reader`:

- `read_rais(filepath, year, dataset, **read_csv_args)` — `dataset` ∈ `{"vinculos", "estabelecimentos"}`
- `read_caged(filepath, date, dataset, **read_csv_args)` — `dataset` ∈ `{"caged", "caged-ajustes", "caged-2020-mov", "caged-2020-for", "caged-2020-exc"}`
- `write_parquet(df, filepath)`
- `decompress(file_metadata)` — invoca o binário `7z` para extrair

---

## Exemplos de Análise

### 1. Qual setor criou mais empregos em 2023?

```python
import polars as pl
from pathlib import Path
from pdet_fetcher.reader import read_rais

df = read_rais(Path("rais_2023_vinculos.csv"), year=2023, dataset="vinculos")

top_setores = (
    df.group_by("cnae_2_subclasse")
    .agg(pl.len().alias("empregos"))
    .sort("empregos", descending=True)
)

print(top_setores)
```

### 2. Evolução do emprego nos últimos 5 anos

```python
import polars as pl
from pdet_fetcher.reader import read_rais
from pathlib import Path

df = pl.concat(
    [
        read_rais(
            Path(f"rais_{y}_vinculos.csv"), year=y, dataset="vinculos"
        ).with_columns(ano=pl.lit(y))
        for y in range(2019, 2024)
    ]
)

evolucao = df.group_by("ano").agg(
    empregos=pl.len(),
    salario_medio=pl.col("valor_remuneracao_media").mean(),
)

print(evolucao.sort("ano"))
```

### 3. Desempenho de mercado em tempo real (Novo CAGED)

```python
import polars as pl
from pathlib import Path
from pdet_fetcher.reader import read_caged

# Ler últimos 12 meses (movimentações no prazo)
arquivos = sorted(Path("dados").glob("cagedmov_*.csv"))[-12:]

df = pl.concat(
    [
        read_caged(f, date=int(f.stem.split("_")[-1]), dataset="caged-2020-mov")
        for f in arquivos
    ]
)

saldo_mensal = (
    df.group_by("competencia_movimentacao")
    .agg(saldo_total=pl.col("saldo_movimento").sum())
    .sort("competencia_movimentacao")
)

print(saldo_mensal)
```

### 4. Diferenças salariais por gênero e setor

```python
import polars as pl
from pdet_fetcher.reader import read_rais

df = read_rais(Path("rais_2023_vinculos.csv"), year=2023, dataset="vinculos")

diferenca = (
    df.group_by(["cnae_2_subclasse", "sexo"])
    .agg(
        salario_medio=pl.col("valor_remuneracao_media").mean(),
        qtd_pessoas=pl.len(),
    )
    .sort(["cnae_2_subclasse", "sexo"])
)

print(diferenca)
```

---

## Tratamento de Dados

A ferramenta detecta e corrige automaticamente:

- **Valores faltantes**: Diferentes representações (espaços, pontos, valores nulos)
- **Formato de números**: Remove espaçamento e converte separadores decimais; o formato (vírgula decimal com ponto de milhar, ou ponto decimal) é identificado pelo conteúdo das colunas numéricas, não pelo separador de campo, e arquivo com formato misto ou ambíguo falha com `ParseError` em vez de gravar valores errados
- **Problemas de encoding**: Suporta latin-1 e utf-8
- **CSVs ragged**: Fixa linhas com número inconsistente de colunas
- **Tipos de dados**: Converte strings em INT64, FLOAT64, BOOLEAN conforme necessário

---

## Referências

- **PDET**: [pdet.mte.gov.br](http://pdet.mte.gov.br/microdados-rais-e-caged)
- **RAIS**: [Documentação Oficial](http://pdet.mte.gov.br/rais)
- **CAGED**: [Documentação Oficial](http://pdet.mte.gov.br/caged)
- **Novo CAGED (2020+)**: [Documentação Oficial](http://pdet.mte.gov.br/novo-caged)

---

## Desenvolvimento

```bash
git clone https://github.com/Quantilica/pdet-fetcher.git
cd pdet-fetcher
uv sync --dev
uv run pytest
```

## Documentação dos dados

O que cada dataset contém, de onde vem, como chega ao lake e os cuidados de uso: [docs/README.md](docs/README.md).

## Licença

MIT — veja [LICENSE](LICENSE).

---

**Última atualização**: Abril de 2026
