# Changelog

Todas as mudanças notáveis deste projeto serão documentadas neste arquivo.

O formato segue [Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/),
e este projeto adere ao [Semantic Versioning](https://semver.org/lang/pt-BR/).

## [0.16.0] - 2027-01-01

### Removido

- Código interno sem chamador sai: `reader._resolve_columns`. Nada muda nos comandos, no catálogo nem no que chega ao lake.

### Descontinuado

- **`wrangling.convert_rais` e `wrangling.convert_caged` emitem `DeprecationWarning` quando usados** (importar não avisa) e serão removidos na próxima versão MAJOR. Use `pdet_fetcher.lake.converter.convert` (comando `pdet-fetcher convert`), que grava o lake particionado, com outro layout.

## [0.15.1] - 2027-01-01

### Corrigido

- **Membro com dados corrompidos (deflate ou lzma) dentro de um `.zip` não derruba mais a conversão para o lake.** O `convert` parava com `zlib.error` ou `lzma.LZMAError`; agora o arquivo entra em `errors` e os demais são convertidos.

## [0.15.0] - 2027-01-01

### Alterado

- **`sync --dry-run` e `pipeline --dry-run` passam a sair com erro quando a listagem da fonte falha, no todo ou em parte.** O resumo (e o `--summary-json`) conta e lista as falhas, com `status` `failed`. Antes, a falha parcial terminava com código 0. O `sync`, o `check` e o `list` mantêm os códigos de saída, os itens baixados e os pedidos à fonte.
- Cada falha de descoberta passa a gerar também uma linha de erro no log, escrita pela `quantilica-cli`.
- A coleta de falhas de descoberta passa a usar o gancho do host; o plugin exige `quantilica-cli>=0.39.0` (com uma versão anterior à 0.38.1, que não tem o gancho, o host avisa da falha ao carregar o plugin e o comando deste coletor não aparece).

## [0.14.1] - 2027-01-01

### Alterado

- **O que era cópia local passa a vir do `quantilica-core` e do `quantilica-analytics` (kit do fetcher).** `cli.py` usa `load_host_app`/`standalone_main`; o `convert` do plugin vem de `lazy_lake_convert`; `contrato()` usa `load_packaged_contract` do `quantilica-analytics`; o `ConvertResult` local dá lugar ao de `quantilica.analytics.lake`. Os testes de molde (identidade, CLI autônoma, `convert` sem o extra e documentação) viram uma classe de `quantilica.core.testing`; o que é próprio da fonte continua nos testes daqui. Nada muda na saída dos comandos; a CLI autônoma deixa de alterar `sys.argv`. Os pisos sobem para `quantilica-core>=0.45.0` e `quantilica-analytics>=0.25.0`.

## [0.14.0] - 2026-12-28

### Removido

- Tabelas posicionais de colunas por ano em `pdet_fetcher.constants` (`RAIS_VINCULOS_COLUMNS`, `RAIS_ESTABELECIMENTOS_COLUMNS`, `CAGED_COLUMNS`, `CAGED_AJUSTES_COLUMNS`, `CAGED_2020_EXC_COLUMNS`, `CAGED_2020_FOR_COLUMNS` e `CAGED_2020_MOV_COLUMNS`), sem uso fora dos testes. A leitura nomeia as colunas pelo cabeçalho do arquivo (`*_HEADER_NAMES` em `pdet_fetcher.constants`) e a conversão para o lake segue os contratos de colunas empacotados em `pdet_fetcher/contratos/`.

## [0.13.1] - 2026-12-22

### Corrigido

- `docs/README.md`: atualiza os links de `caged-2020-*` para `novo-caged-*`.

### Adicionado

- Contratos de colunas tipados (`contract_version = 2`) empacotados em `src/pdet_fetcher/contratos/` para todos os 7 datasets (`caged`, `caged-ajustes`, `novo-caged-mov`, `novo-caged-for`, `novo-caged-exc`, `rais-estabelecimentos` e `rais-vinculos`), com nomes padronizados, tipagem explícita e suporte a separador decimal misto (`,` e `.`).
- Regras de renomeação do acervo bruto (`quantilica.renomeacoes`) migrando os identificadores `caged-2020-*` para `novo-caged-*`, mantendo leitura transitória das pastas legadas durante a migração.

### Alterado

- `docs/datasets/`: páginas e esquemas de referência atualizados para os 7 datasets (incluindo a renomeação de `caged-2020-*` para `novo-caged-*`).

## [0.12.3] - 2026-12-09

### Alterado

- `rais-vinculos`: o esquema de referência é regerado a partir do lake completo (97 colunas, com os 20 nomes novos de 2023 em diante) e o dicionário de variáveis cobre as 97, com o período de cada coluna. A página registra que 2023 a 2025 estão convertidos em seis macrorregiões e que falta converter a macrorregião `ni` de 2022 a 2025 (e `sp` de 1986, republicado).

## [0.13.0] - 2026-12-22

### Adicionado

- Teste do catálogo (`meta.datasets`, `GROUP_DATASETS` e os padrões de nome do FTP), sem rede.

### Alterado

- Os dados de teste saíram de `tests/data/` para `tests/fixtures/`.
- `sql/` virou `docs/sql/`, com a descrição no `docs/README.md`; o conteúdo útil de `DOCUMENTACAO.md` (ajustes do CAGED e CAGED-EEC) foi para o `docs/README.md` e o arquivo da raiz saiu.

## [0.12.2] - 2026-12-03

### Corrigido

- **Novo CAGED de 2023-08 e 2023-09 lido com o ponto decimal como milhar.** Os arquivos `caged-2020-mov`, `caged-2020-for` e `caged-2020-exc` desses dois meses usam `;` como separador de campo e ponto como decimal (`2202.78`, horas `37.5`); o leitor escolhia o formato pelo separador de campo e apagava o ponto, gravando 220278 (valores multiplicados por 10 a 10.000 em `salario_mensal`, `valor_salario_fixo` e `quantidade_horas_semanais_contratadas`). Quem já converteu esses seis arquivos precisa reconverter (o hash do bruto não muda).
- `read_rais` e `read_caged` identificam o formato decimal pelo conteúdo das colunas numéricas (`convert_columns_dtypes(decimal_separator="auto")`), com guardas: formato misto (`1633,38` e `2202.78` no mesmo arquivo) ou valor com ponto fora do formato escolhido levanta `ParseError` com a coluna e exemplos, e o arquivo sem vírgula cujos valores com ponto têm todos exatamente três casas (`1.500`, `2.000`) é ambíguo e também falha, salvo nos arquivos separados por `,`, em que o ponto é sempre decimal.
- Milhar repetido (`1.234.567,89`) deixa de falhar: só o primeiro ponto era removido.

## [0.12.1] - 2026-12-01

### Alterado

- **Conversão para o lake mais rápida.** O build abre uma única conexão DuckDB por dataset (`LakeWriter.session()` do `quantilica-analytics` 0.16.0), em vez de uma por arquivo. O resultado no lake é o mesmo; a economia é de 10 a 35 ms por arquivo. O piso de `quantilica-analytics` sobe para 0.16.0.

## [0.12.0] - 2026-11-28

### Adicionado
- `fetch`: `ListingError` (descoberta que não produziu o que a fonte tem de ter), `list_dataset(dataset)`, `warn_unrecognized_names()` e `GROUP_DATASETS`.
- `plugin`: `list_group(grupo)` devolve as entradas e as falhas de descoberta do grupo, dataset a dataset.

### Alterado
- `read_rais` e `read_caged` leem o CSV por `quantilica.analytics.reader.read_csv_resilient` (com o encoding de cada formato, explícito), em vez de `pl.read_csv`. A saída não muda (teste contra um golden da leitura anterior); a leitura passa a remover bytes nulos de arquivos malformados.
- CI e infraestrutura alinhados ao template (fetcher-template v0.2.1).

### Corrigido
- CI: o pyproject declara o PyPI antes do índice Quantilica (`[[tool.uv.index]]`), e o workflow perde `--index` e `--index-strategy`. Com a estratégia padrão `first-index`, o `uv sync` só consulta o índice para o que não está no PyPI (`quantilica-analytics`) e deixa de receber o 503 intermitente que o GitHub Pages devolve a caminhos inexistentes.
- `fetch`/`plugin`: mudança de formato da listagem do FTP ou de nome de arquivo deixa de virar lista vazia com saída 0. (1) Linha do `LIST` fora do formato (e data impossível, que antes dava `ValueError`) é contada e vai a WARNING com a contagem e até cinco exemplos; listagem em que nenhuma linha tem o formato esperado levanta `ListingError`. (2) Nome de arquivo que nenhum padrão conhecido reconhece (de nenhum dataset nem de documentação; os nomes de outro dataset do mesmo diretório, os documentos e os comunicados `.htm`/`.html` não contam) vai a WARNING por diretório, com a contagem e até cinco exemplos. (3) Dataset que termina sem nenhum arquivo reconhecido, e diretórios de data que a listagem não traz mais no formato esperado, são falha de descoberta (`ListingError`), assim como o diretório recusado pelo servidor (550) ou a rede que esgotou as tentativas, dataset a dataset: a falha de um não derruba os demais. No `sync` direto vira o erro `descoberta:<dataset>` no resultado e no `--summary-json` (sai 3 se algo baixou e 1 se nada baixou). No `check`, vira um item `skip-unavailable` com motivo `listing-error` (a causa em `entry["error"]` e `entry["error_class"]`), o `check` sai 0 e grava o plano dos demais; o `sync --from-plan` (`quantilica-cli` 0.30.1) conta o item como erro. `pdet_list_datasets` levanta `ListingError` se algum dataset do grupo falhou.

## [0.11.0] - 2026-11-14

### Adicionado
- Testes: identidade do registro conferida.
- `reader.extracted_data`: descompacta o ZIP/7z numa pasta que sempre é removida ao sair do `with`.
- Testes: guarda de sessão que falha a suíte se sobrar `pdet*` ou `quantilica_extract_*` no `TMPDIR`.

### Alterado
- Requer `quantilica-core>=0.22.0`.

### Corrigido
- A conversão da RAIS e do CAGED e `extract_columns_for_dataset` não deixam mais pastas `pdet*` no `/tmp` quando a leitura falha ou é interrompida; `decompress()` também remove a pasta se a extração falhar.

## [0.10.0] - 2026-11-14

### Alterado
- `FetcherInfo.licenca` passa a declarar a licença da fonte: Sem licença declarada; dados públicos pela Lei 12.527/2011 (LAI) e Decreto 8.777/2016.

## [0.9.0] - 2026-11-10

### Adicionado
- Documentação dos dados em `docs/`, conforme a norma de documentação dos dados: página da fonte, página e dicionário de todas as variáveis e esquema de referência para cada um dos sete datasets. Um teste a verifica.
- O fetcher declara os fatos da fonte (`FetcherInfo`: id canônico, apelidos, órgão, licença, página e cadência) para o registro de fetchers da Quantilica.

### Alterado
- Requer `quantilica-core>=0.19.0` (e `quantilica-cli>=0.17.0` como host).
- Exige `quantilica-analytics>=0.11.2` no extra `analysis`: as versões 0.10.0 a 0.11.1 recusavam os pacotes da RAIS de 2023 em diante, cujo arquivo de dados termina em `.COMT`, e os ZIPs que não têm `.csv` ou `.txt`.
- README: o programa `7z` (`7zz`/`7za`) é requisito para extrair os arquivos `.7z`; instruções para Fedora, Debian/Ubuntu e Windows. <!-- hygiene-ok -->
- CI: instala o `7z` para que o teste com arquivo `.7z` real não seja pulado.
- A chave do arquivo bruto no lake passa a ser montada com `composite_file_key` do `quantilica-core` (nome do arquivo e, quando houver, o membro do ZIP), sem mudar as partições.

## [0.8.3] - 2026-11-04

### Corrigido
- Sem o extra `analysis`, o comando `convert` termina com código 1 e a instrução de instalação (`quantilica install pdet --extra analysis`), sem traceback.

### Alterado
- Os tipos das chaves de partição vêm de `partition_types_for` do `quantilica-core`, com resultado idêntico no lake.

## [0.8.2] - 2026-11-04

### Corrigido
- Política de frescor volta a F1 (`HEAD_OR_MANIFEST`): `REMOTE_ONLY` (F3, para fontes sem validadores) causava re-download diário de fontes com Last-Modified/ETag, porque descartava o Last-Modified e o nome do arquivo caía em `@hoje`.

### Alterado
- Exige `quantilica-core>=0.16.0`.

## [0.8.1] - 2026-10-29

### Corrigido
- O catálogo de `rais-vinculos` passa a incluir `RAIS_VINC_PUB_NI.7z` (vínculos sem UF identificada, publicados de 2022 em diante), que era ignorado sem aviso. No lake, esses arquivos ficam em `regiao=ni`. Rode `sync` para baixar os arquivos que faltam.

## [0.8.0] - 2026-10-27

### Alterado
- **Incompatível:** `convert` deixa de gravar um `.parquet` por ano ao lado dos arquivos baixados e passa a escrever num lake de Parquet particionado no estilo Hive: `<lake>/pdet/<dataset>/<chave>=<valor>/<arquivo>.parquet`. Não há modo de layout antigo; reconverta os arquivos baixados no novo layout. As partições vêm do nome do arquivo (ou da pasta) e não são gravadas dentro do Parquet:
  - `rais-vinculos`: `ano` e `regiao` (`rais-vinculos_2025-sul` → `ano=2025/regiao=sul`; sem região, `regiao=__HIVE_DEFAULT_PARTITION__`);
  - `rais-estabelecimentos`: `ano`;
  - `caged`, `caged-ajustes`, `caged-2020-mov`, `caged-2020-for` e `caged-2020-exc`: `ano` e `mes` (`caged_201901` → `ano=2019/mes=01`; arquivos anuais, como `caged-ajustes_2002`, ficam em `mes=__HIVE_DEFAULT_PARTITION__`).
- **Incompatível:** `convert` e `pipeline` passam a usar os comandos padrão do ecossistema. `convert` recebe `-i/--input` (diretório dos arquivos baixados), `--lake` (raiz do lake, com `-o/--output` como sinônimo; padrão `QUANTILICA_LAKE_DIR`), `--dataset` (repetível) e `--force`. `pipeline` ganha `--lake` (`--parquet-dir` segue aceito). O relatório final mostra arquivos convertidos, pulados e com erro, e o comando sai com código 1 se houver erro. Sem o extra `analysis`, `convert` e `pipeline` saem com código 1 e a dica de instalação.
- As colunas do lake são gravadas como texto, com nomes normalizados. Nas republicações de 2026 da RAIS (Vínculos e Estabelecimentos), o sufixo `- Código` dos cabeçalhos é removido (`municipio_codigo` → `municipio`), para que os anos tenham os mesmos nomes.

### Adicionado
- `pdet_fetcher.lake` (requer o extra `analysis`): `converter.convert(input_dir, lake_dir, datasets=None, force=False)` devolve as contagens `converted` e `skipped` e a lista `errors`. A leitura é em streaming (DuckDB), com suporte a `.7z` e `.zip`.
- Idempotência por `sha256`: um arquivo já presente no lake com o mesmo `sha256` é pulado. Quando o PDET republica um arquivo (mesmo nome, outra data `@AAAAMMDD`), só a versão mais recente é convertida e ela substitui o Parquet anterior em vez de acumular arquivos.
- Arquivos sem as colunas obrigatórias (por exemplo, uma página HTML de erro salva como CSV) e arquivos compactados corrompidos são recusados e listados no relatório, sem interromper os demais.
- Ponto de entrada `quantilica.lake` (`pdet`), para ferramentas localizarem o conversor sem importar o pacote.
- Cada dataset do lake ganha um `_dataset.json` com o descritor (partições e tipos), e cada Parquet leva os metadados de proveniência (`quantilica.*`).
- O lake lê o Novo CAGED como UTF-8 (como `read_caged`) e os demais datasets como latin-1; a RAIS é lida com `;` e, se o cabeçalho não bater, com `,` (formato de 2026).
- Dependência `quantilica-core` atualizada para `>=0.13.0` e, no extra `analysis`, `quantilica-analytics` para `>=0.5.0`: são as primeiras versões com o contrato e o escritor do lake.

## [0.7.0] - 2026-10-21

### Alterado
- Novo CAGED (`caged-2020-mov`, `-for`, `-exc`): a coluna `seção` (seção da CNAE 2.0,
  uma letra) passa a se chamar `cnae_2_secao`; antes saía como `cnae_2`, nome que no
  CAGED e na RAIS é a classe da CNAE 2.0 (5 dígitos). Quem lia `cnae_2` do Novo CAGED
  precisa trocar o nome.
- Colunas indicadoras (`BOOLEAN_COLUMNS`): `"0"` → `False`, `"1"` → `True`, `"9"`
  (não identificado) → nulo; qualquer outro código levanta `ParseError`. Antes, todo
  código diferente de zero virava `True`, inclusive o `9` que o Novo CAGED publica em
  `indicador_trabalho_parcial` e `indicador_trabalho_intermitente`, o CAGED ajustes em
  `indicador_aprendiz` e `indicador_portador_deficiencia` e a RAIS Vínculos em
  `indicador_cei_vinculado` e `indicador_simples`.

### Corrigido
- Novo CAGED: `indicador_aprendiz` tinha um espaço no fim do nome
  (`"indicador_aprendiz "`), não era reconhecido como booleano e chegava como texto.
- Novo CAGED: `valor_salario_fixo` passa a numérico (decimal com vírgula, como
  `salario_mensal`); `competencia_declarada` e `competencia_exclusao` passam a inteiro
  (AAAAMM), como `competencia_movimentacao`. `competencia_declarada` do CAGED ajustes
  também passa a inteiro.

### Adicionado
- `read_caged` e `read_rais(dataset="estabelecimentos")` nomeiam as colunas pelo
  cabeçalho do arquivo, como `read_rais(dataset="vinculos")` desde a 0.6.0
  (`CAGED_HEADER_NAMES`, `CAGED_AJUSTES_HEADER_NAMES`, `NOVO_CAGED_HEADER_NAMES`,
  `RAIS_ESTABELECIMENTOS_HEADER_NAMES`, `RAIS_ESTABELECIMENTOS_1985_2001_HEADER_NAMES`;
  `resolve_columns`, `resolve_caged_columns`, `resolve_rais_estabelecimentos_columns`).
  Os mapas cobrem os 24 layouts publicados no FTP da PDET em 2026-10-21 (561 arquivos:
  CAGED 2007-2019, CAGED ajustes 2002-2019, Novo CAGED 2020-2026 e RAIS
  Estabelecimentos 1985-2025) e reproduzem os nomes posicionais anteriores em todos
  eles, salvo as duas mudanças do Novo CAGED acima (teste com um cabeçalho real de cada
  layout em `tests/data/pdet_headers.tsv`). Cabeçalho desconhecido ou nome canônico
  repetido levanta `ParseError`.
- RAIS Estabelecimentos: "UF" é a sigla (`sigla_uf`) nos arquivos de 1985 a 2001, de
  cabeçalhos em maiúsculas, e o código (`id_uf`) de 2002 em diante; o estilo do
  cabeçalho escolhe o mapa.
- `read_caged` detecta o separador como `read_rais` (`","` → ponto decimal).
- `normalize_header` remove o BOM.

As constantes posicionais (`CAGED_COLUMNS`, `CAGED_2020_*_COLUMNS`,
`RAIS_ESTABELECIMENTOS_COLUMNS` etc.) continuam exportadas, mas os leitores não as usam
mais.

## [0.6.1] - 2026-10-20

### Corrigido
- `reader.py` e `wrangling.py`: sem o extra `analysis`, importar esses módulos
  levantava `ModuleNotFoundError` cru de `polars` ou `quantilica.analytics`. Agora
  falham com `ImportError` acionável orientando o extra
  (`uv add 'pdet-fetcher[analysis]' --index https://index.quantilica.com/simple/`),
  no padrão do `anp-fetcher`.

## [0.6.0] - 2026-10-19

### Corrigido
- RAIS Vínculos: as republicações de 2026 no FTP da PDET (2023, 2024 e 2025) mudaram
  de formato: separador `,`, decimal com ponto, campos entre aspas, 62 colunas e outra
  ordem nas faixas das posições 14 a 16 (`Faixa Rem Média (SM)`, `Faixa Hora Contrat`,
  `Faixa Rem Dez (SM)`). Com o mapeamento por posição, `read_rais` falhava no polars 2
  (60 nomes para 62 colunas); num polars que aceitasse, a conversão numérica lia o
  ponto decimal como separador de milhar (2.956,01 virava 295.601) e as três faixas
  ficavam com os nomes trocados.
- `convert_columns_dtypes` ganha `decimal_separator` (`","` por padrão, o comportamento
  anterior; `"."` para o formato novo); `read_rais` escolhe pelo separador do arquivo.

### Adicionado
- `read_rais(dataset="vinculos")` nomeia as colunas pelo cabeçalho do arquivo
  (`RAIS_VINCULOS_HEADER_NAMES`, `normalize_header`, `resolve_rais_vinculos_columns`),
  e não mais pela posição do layout do ano. O mapa cobre os 17 layouts de 1985 a 2025
  e reproduz exatamente os nomes posicionais anteriores em todos os layouts antigos
  (teste com um cabeçalho real de cada layout em `tests/data/`). Cabeçalho
  desconhecido ou dois cabeçalhos com o mesmo nome canônico levantam `ParseError`.
- Colunas novas do formato de 2026: `indicador_vinculo_abandonado` (booleana) e
  `categoria_trabalhador`; incluídas em `sql/rais_vinculos.sql`.
- `write_parquet` grava com `quantilica.analytics.writer.to_parquet` e herda a
  proveniência `quantilica.*` do manifesto do arquivo bruto quando há um só.

### Alterado
- Pisos de dependência: `quantilica-core>=0.12.0` e, no extra `analysis`,
  `quantilica-analytics>=0.4.0`.
- RAIS Estabelecimentos continua nomeada por posição; o formato de 2026 desse dataset
  não foi conferido. Como em Vínculos, arquivo separado por `,` passa a ser lido com
  ponto decimal.

## [0.5.5] - 2026-10-14

### Corrigido
- `plugin.py`: a dica de instalação do extra `analysis` mandava `pip install pdet-fetcher[analysis]`, que não funciona para fetchers do Fluxo B (fora do PyPI), e o Rich ainda engolia o `[analysis]` por tratá-lo como marcação, deixando só `pip install pdet-fetcher`. Agora a mensagem é `quantilica install pdet --extra analysis`.
- Listagem do Novo CAGED (`caged-2020-*`): `_list_variation_files` agora desce no
  diretório `<ano>/<anomês>/` (até 2 níveis de diretórios de data) para alcançar os
  arquivos `CAGEDEXC/CAGEDFOR/CAGEDMOV`; antes a listagem parava no diretório do ano
  e nenhum arquivo do Novo CAGED era coletado. `plugin.pdet_path_builder` também
  passa a rotear as entradas `caged-2020-{exc,for,mov}` para `get_caged_2020_filepath`
  (antes caíam no caminho de fallback).

### Alterado
- `README.md`: a seção de instalação deixa de mandar `pip install` (fetchers do Fluxo B não estão no PyPI) e passa a mostrar `quantilica install pdet` (com `--extra analysis`) e `uv add --index` para uso como biblioteca.
- `cli.py` protege o import do plugin; sem o host a CLI standalone sai com código 1 e orienta `quantilica install pdet`.
- `reader.decompress` agora delega a descompressão de arquivos brutos para `quantilica.core.files.decompress_archive`, eliminando invocação direta de subprocesso `7z`.
- Remoção de instância estática global de `FtpClient` no escopo do módulo `fetch.py`.

## [0.5.4] - 2026-10-02

### Corrigido
- Refatoração de `cli.py` para o padrão canônico de thin wrapper sobre
  `plugin.py` (`from .plugin import app`), eliminando `ImportError` de
  `fetch_caged`/`fetch_rais` na importação do módulo.

## [0.5.3] - 2026-10-02

### Corrigido
- Remoção de `polars>=1.0.0` de `[project.dependencies]`, assegurando a adesão estrita ao princípio de Pure Fetcher.
- Manutenção de `polars>=1.39` exclusivamente em `[project.optional-dependencies].analysis`.
- Atualização do workflow `.github/workflows/test.yml` para instalar `--extra analysis` no `uv sync`.

## [0.5.2] - 2026-08-31
### Corrigido
- Quitação de dívida de lint (E501/docstrings longas) herdada dos sweeps de
  documentação de 2026-08-14; nenhum comportamento alterado.

## [0.5.1] - 2026-08-10
### Corrigido
- Atualizada dependência `quantilica-core` para `>=0.5.0` devido às novas assinaturas requeridas pelo CLI.
- Adicionada dependência implícita do `polars>=1.0.0` requerida pelo `reader.py`.

## [0.5.0] - 2026-08-10
### Alterado
- Migração completa da CLI para utilização da SDK unificada (`FetcherApp`).
- Remoção do gerenciamento manual de cliente FTP (`ftplib`) em favor do `FtpClient` provido pelo `quantilica-core`.

## [0.4.0] - 2026-08-07
### Alterado
- Refatoração arquitetural: Remoção de dependências (`quantilica-cli` e `quantilica-catalog`) e limpeza de imports. Os fetchers agora são pacotes de extração puros, dependendo estritamente do `quantilica-core`.

## [0.2.0] - 2026-05-19

Primeira entrada em formato Keep a Changelog; documenta o estado do pacote nesta
versão.

### Adicionado

- Coleta de microdados de RAIS e CAGED via FTP da PDET, com leitura inteligente
  (detecção de formato, codificação e estrutura) e correção de CSVs "ragged".
- Conversão de tipos (strings → números, booleanos e categóricas) e processamento
  com Polars.
- CLI standalone e plugin Typer para o `quantilica-cli` (`quantilica pdet`).
