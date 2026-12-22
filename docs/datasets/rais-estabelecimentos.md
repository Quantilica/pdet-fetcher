---
dataset:
  id: "rais-estabelecimentos"
  fonte: "pdet"
  titulo: "RAIS - estabelecimentos (microdados)"
  resumo: "Microdados anuais da RAIS por estabelecimento, de 1985 em diante, com o estoque de vínculos e a atividade econômica."
  orgao: "Ministério do Trabalho e Emprego (MTE), Programa de Disseminação das Estatísticas do Trabalho (PDET)"
  pagina_oficial: "ftp://ftp.mtps.gov.br/pdet/microdados/RAIS/"
  licenca: "Não informada pela fonte. O Comunicado MTPS 192/12 e a Nota Técnica MTPS 088/12 (ftp://ftp.mtps.gov.br/pdet/microdados/) descrevem os microdados como não identificados e não declaram licença nem termo de uso"
  periodicidade: "anual (o ano-base é publicado no ano seguinte, com republicações)"
  cobertura: {inicio: "1985", fim: "2025"}
  unidade: "estabelecimento declarante da RAIS no ano-base"
  granularidade: {espacial: "município do estabelecimento", temporal: "ano"}
  formato_bruto: "7z (ou ZIP) com um TXT por ano, latin-1, separador ponto e vírgula; republicações de 2023 em diante em CSV com vírgula, aspas e extensão .COMT"
  lake: {estado: convertido, particoes: [ano], chave: [], colunas: 27}
  unidades_de_medida:
    quantidade_vinculos_ativos: "vínculos"
    quantidade_vinculos_clt: "vínculos"
    quantidade_vinculos_estatutarios: "vínculos"
  dados_pessoais: "nenhum"
  eras:
  - {desde: "1995-01", mudanca: "entram classe CNAE/95, natureza jurídica e indicador de RAIS negativa"}
  - {desde: "1996-01", mudanca: "entram bairros de Fortaleza e do Rio e regiões administrativas do DF"}
  - {desde: "1999-01", mudanca: "entram indicadores de CEI vinculado, PAT e SIMPLES"}
  - {desde: "2001-01", mudanca: "o estoque se divide em CLT e outros e estatutários"}
  - {desde: "2002-01", mudanca: "os nomes das colunas passam a ser os longos (Qtd Vínculos…)"}
  - {desde: "2006-01", mudanca: "entra a CNAE 2.0 (classe e subclasse)"}
  - {desde: "2014-01", mudanca: "entram o CEP do estabelecimento e o subsetor IBGE"}
  - {desde: "2023-01", mudanca: "republicações em CSV com vírgula e extensão .COMT; o conversor as lê (ver Conteúdo)"}
  revisado_em: "2026-11-10"
  versao_fetcher: "0.8.3"
---

# RAIS - estabelecimentos (microdados)

## Resumo

Os microdados de estabelecimentos da RAIS trazem um registro por estabelecimento que declarou, com o município, a atividade econômica, o tamanho, a natureza jurídica e o estoque de vínculos ativos em 31/12. Servem para contar estabelecimentos e empregos por município e atividade.

Não há dados pessoais: a unidade é o estabelecimento (CNPJ ou CEI), mas a fonte não traz o número do estabelecimento. O CEP aparece a partir do layout de 2014.

## Ficha técnica

<!-- gerado:ficha -->

| Campo | Valor |
|---|---|
| Dataset | `pdet/rais-estabelecimentos` |
| Órgão | Ministério do Trabalho e Emprego (MTE), Programa de Disseminação das Estatísticas do Trabalho (PDET) |
| Página oficial | ftp://ftp.mtps.gov.br/pdet/microdados/RAIS/ |
| Licença | Não informada pela fonte. O Comunicado MTPS 192/12 e a Nota Técnica MTPS 088/12 (ftp://ftp.mtps.gov.br/pdet/microdados/) descrevem os microdados como não identificados e não declaram licença nem termo de uso |
| Periodicidade | anual (o ano-base é publicado no ano seguinte, com republicações) |
| Cobertura | 1985 a 2025 |
| Unidade (uma linha) | estabelecimento declarante da RAIS no ano-base |
| Granularidade | espacial: município do estabelecimento; temporal: ano |
| Formato bruto | 7z (ou ZIP) com um TXT por ano, latin-1, separador ponto e vírgula; republicações de 2023 em diante em CSV com vírgula, aspas e extensão .COMT |
| Estado no lake | convertido |
| Partições | `ano` |
| Chave | — |
| Colunas | 27 |
| Unidades de medida | `quantidade_vinculos_ativos`: vínculos; `quantidade_vinculos_clt`: vínculos; `quantidade_vinculos_estatutarios`: vínculos |
| Dados pessoais | nenhum |
| Eras | 1995-01: entram classe CNAE/95, natureza jurídica e indicador de RAIS negativa; 1996-01: entram bairros de Fortaleza e do Rio e regiões administrativas do DF; 1999-01: entram indicadores de CEI vinculado, PAT e SIMPLES; 2001-01: o estoque se divide em CLT e outros e estatutários; 2002-01: os nomes das colunas passam a ser os longos (Qtd Vínculos…); 2006-01: entra a CNAE 2.0 (classe e subclasse); 2014-01: entram o CEP do estabelecimento e o subsetor IBGE; 2023-01: republicações em CSV com vírgula e extensão .COMT; o conversor as lê (ver Conteúdo) |
| Revisado em | 2026-11-10 |
| Versão do fetcher | 0.8.3 |

## Origem e coleta

- O fetcher baixa os arquivos do FTP do PDET (`ftp://ftp.mtps.gov.br/pdet/microdados/RAIS/`), um por ano, e guarda em `rais-estabelecimentos/<ano>/rais-estabelecimentos_<ano>@AAAAMMDD.7z` (alguns anos vêm em `.zip`). O lake converte a versão mais recente de cada ano.
- Conferido no bruto em 2026-11-10: 41 arquivos, de 1985 a 2025, uma versão cada.
- Os layouts por período (`RAIS_estabelecimento_layout*.xls`) estão na pasta de documentação do FTP.

## Conteúdo

- Uma linha por estabelecimento e ano. Nos anos amostrados o número de linhas cresce de 1,09 milhão (1985) a 8,3 milhões (2015); a republicação de 2025 tem 13,48 milhões de linhas.
- Cobertura nominal (listagem do bruto, 2026-11-10): ano-base de 1985 a 2025, sem lacunas.
- Amostra convertida (não é o conjunto inteiro): 16 anos, mais 2023, 2024 e 2025 (abaixo): 1985, 1986, 1989, 1991, 1993, 1994, 1995, 1996, 1997, 1998, 1999, 2001, 2002, 2005, 2006, 2015. As colunas e linhas abaixo valem para esses anos.
- Conferência de linhas: em todos os anos convertidos o número de linhas do lake é o do TXT menos o cabeçalho (por exemplo 2015: 8.314.306).
- **2023 a 2025: convertidos e conferidos.** Os três arquivos do período têm o dado em `RAIS_ESTAB_PUB.COMT`. O conversor os lê (a partir do `quantilica-analytics` 0.11.2; antes recusava o arquivo com "contains no data files"). Em cada um o número de linhas do Parquet é igual ao do arquivo menos o cabeçalho: 2023, 11.768.420; 2024, 13.186.059; 2025, 13.481.949. Os três têm as mesmas 23 colunas, listadas abaixo.

## Variáveis

Os nomes vêm do cabeçalho de cada arquivo, normalizado. Os layouts mudam muito entre períodos e o mesmo conceito aparece com nomes diferentes (`estoque`, `qtd_vinculos_ativos`); a coluna Período mostra os anos amostrados em que cada nome aparece. Os rótulos vêm dos layouts oficiais. Todas as colunas são texto.

| Coluna no lake | Na fonte | Tipo | Descrição | Unidade / códigos | Período |
|---|---|---|---|---|---|
| `codigo_bairro_sp` | `Bairros SP` / `Bairros SP - Código` / `BAIRR SP` | texto | Código do bairro no município de São Paulo. | — | — |
| `codigo_bairro_fortaleza` | `Bairros Fortaleza` / `Bairros Fortaleza - Código` / `BAIRRO FORT` | texto | Código do bairro no município de Fortaleza. | — | — |
| `codigo_bairro_rj` | `Bairros RJ` / `Bairros RJ - Código` / `BAIRRO RJ` | texto | Código do bairro no município do Rio de Janeiro. | — | — |
| `codigo_cnae_2_classe` | `CNAE 2.0 Classe` / `CNAE 2.0 Classe - Código` | texto | Código da classe de atividade econômica na CNAE 2.0 (5 dígitos). | — | — |
| `codigo_cnae_95_classe` | `CNAE 95 Classe` / `CNAE 95 Classe - Código` / `CLAS CNAE 95` | texto | Código da classe de atividade econômica na CNAE 95 (5 dígitos). | — | — |
| `codigo_distrito_sp` | `Distritos SP` / `Distritos SP - Código` / `DISTRITO SP` | texto | Código do distrito no município de São Paulo. | — | — |
| `quantidade_vinculos_clt` | `Qtd Vínculos CLT` / `EST CLT OUT` | inteiro | Estoque de vínculos CLT e outros regimes ativos em 31/12. | vínculos | — |
| `quantidade_vinculos_ativos` | `Qtd Vínculos Ativos` / `ESTOQUE` | inteiro | Estoque de vínculos ativos em 31/12. | vínculos | — |
| `quantidade_vinculos_estatutarios` | `Qtd Vínculos Estatutários` / `ESTOQUE ESTA` | inteiro | Estoque de vínculos estatutários ativos em 31/12. | vínculos | — |
| `indicador_atividade_ano` | `Ind Atividade Ano` / `Ind Atividade Ano - Código` | texto | Código indicador de atividade no ano (0 não, 1 sim, 9 não identificado). | — | — |
| `indicador_cei_vinculado` | `Ind CEI Vinculado` / `Ind CEI Vinculado - Código` / `IND CEI VINC` | lógico | Indicador de CEI vinculado ao estabelecimento (1 verdadeiro, 0 falso). | — | — |
| `indicador_participante_pat` | `Ind Estab Participa PAT` / `Ind Estab Participante PAT - Código` / `Ind Estab Participante PAT` / `IND PAT` | texto | Código indicador de participação no PAT (0 não, 1 sim, 9 não identificado). | — | — |
| `indicador_rais_negativa` | `Ind Rais Negativa` / `Ind RAIS Negativa - Código` / `IND RAIS NEG` | texto | Código indicador de RAIS negativa (0 não, 1 sim, 2 código da fonte). | — | — |
| `indicador_participante_simples` | `Ind Simples` / `Ind Estab Participante SIMPLES - Código` / `Ind Estab Participante SIMPLES` / `IND SIMPLES` | lógico | Indicador de estabelecimento optante pelo Simples Nacional (1 verdadeiro, 0 falso). | — | — |
| `codigo_municipio_ibge_6` | `Município` / `Município - Código` / `MUNICIPIO` | texto | Código do município segundo o IBGE sem o dígito verificador (6 dígitos). | — | — |
| `codigo_natureza_juridica` | `Natureza Jurídica` / `Natureza Jurídica - Código` / `NAT JURID` | texto | Código da natureza jurídica do estabelecimento (4 dígitos). | — | — |
| `codigo_natureza_estabelecimento` | `NAT ESTB` | texto | Código da natureza do estabelecimento (layout de 1994). | — | — |
| `codigo_regiao_adm_df` | `Regiões Adm DF` / `Região Adm DF - Código` / `Região Adm DF` / `REG ADM DF` | texto | Código da região administrativa do Distrito Federal. | — | — |
| `codigo_cnae_2_subclasse` | `CNAE 2.0 Subclasse` / `CNAE 2.0 Subclasse - Codigo` | texto | Código da subclasse de atividade econômica na CNAE 2.0 (7 dígitos). | — | — |
| `codigo_tamanho_estabelecimento` | `Tamanho Estabelecimento` / `Tamanho Estabelecimento - Código` / `TAMESTAB` | texto | Código da faixa de tamanho do estabelecimento pelo número de vínculos ativos em 31/12. | — | — |
| `codigo_tipo_estabelecimento` | `Tipo Estab` / `Tipo Estabelecimento - Código` / `Tipo Estabelecimento` / `TIPO ESTBL` / `TIPO ESTB` | texto | Código do tipo de estabelecimento (1 CNPJ, 3 CEI, 5 CAEPF, 6 CNO, 9 não identificado). | — | — |
| `nome_tipo_estabelecimento` | `Tipo Estab_1` | texto | Descrição do tipo de estabelecimento (segunda coluna de mesmo título nos layouts 2002 a 2022). | — | — |
| `codigo_tipo_identificacao` | `TIPO IDENT` | texto | Código do tipo de identificação do estabelecimento (layouts 1985 a 1993). | — | — |
| `codigo_ou_sigla_uf` | `UF` / `UF - Código` | texto | Unidade da federação do estabelecimento (sigla até 2001; código IBGE a partir de 2013). | — | — |
| `codigo_subsetor_ibge` | `IBGE Subsetor` / `IBGE Subsetor - Código` / `SUBS IBGE` | texto | Código do subsetor econômico segundo o IBGE. | — | — |
| `codigo_subatividade_ibge` | `SUBATIV IBGE` | texto | Código da subatividade econômica segundo o IBGE (layouts 1985 a 1994). | — | — |
| `codigo_cep_estabelecimento` | `CEP Estab` | texto | CEP declarado pelo estabelecimento (preservado como texto). | — | — |

## No lake

- Dataset `pdet/rais-estabelecimentos`, particionado por `ano`: `ano=2015/rais-estabelecimentos_2015.parquet`; um Parquet por ano. O ano vem do nome do arquivo.
- O conversor extrai o TXT (7z ou ZIP), lê com DuckDB (latin-1, `;` ou `,`) e aplica o contrato empacotado (`contratos/rais-estabelecimentos.columns.toml`, `schema_version = 2`), unificando sinônimos entre eras. Quantidades de vínculos são `int32`, indicadores binários estritos são `bool` e demais códigos permanecem `string`. Exige `codigo_municipio_ibge_6`.
- Cabeçalhos com ` - Código` (2023 em diante) perdem o sufixo apenas para nomes conhecidos.
- O cabeçalho de 2002 em diante tem dois títulos `Tipo Estab`; o segundo vira `tipo_estab_1`.
- Chave: não há. Nulos: nenhum nas colunas da amostra.
- Colunas das republicações de 2023 em diante (as mesmas 23 em 2023, 2024 e 2025): `bairros_sp`, `bairros_fortaleza`, `bairros_rj`, `cnae_2_0_classe`, `cnae_95_classe`, `distritos_sp`, `qtd_vinculos_clt`, `qtd_vinculos_ativos`, `qtd_vinculos_estatutarios`, `ind_atividade_ano`, `ind_cei_vinculado`, `ind_estab_participante_pat` (antes `ind_estab_participa_pat`), `ind_rais_negativa`, `ind_estab_participante_simples` (antes `ind_simples`), `municipio`, `natureza_juridica`, `regiao_adm_df` (antes `regioes_adm_df`), `cnae_2_0_subclasse`, `tamanho_estabelecimento`, `tipo_estabelecimento` (antes `tipo_estab`), `uf`, `ibge_subsetor` e `cep_estab`.

## Cuidados de uso

- **Lacuna na amostra convertida.** Dos 41 anos do bruto, 19 foram convertidos e conferidos (os 16 da amostra mais 2023, 2024 e 2025); os outros 22 anos não foram convertidos nesta conferência.
- **Tipos no lake.** O conversor aplica `schema_version = 2`; `codigo_ou_sigla_uf` mistura sigla (até 2001) e código IBGE (a partir de 2013), e `indicador_rais_negativa` é `string` aparada (inclui código `2`).
- **Nomes diferentes para o mesmo conceito.** O estoque de vínculos é `estoque` (1985 a 2001), `est_clt_out` e `estoque_esta` (2001) e `qtd_vinculos_*` (2002 em diante); `tamestab` e `tamanho_estabelecimento`; `nat_jurid` e `natureza_juridica`.
- **Município vs UF.** `uf` falta nos anos 2002, 2005 e 2006 da amostra: derive a UF dos dois primeiros dígitos de `municipio`.
- **Estoque ≠ vínculos totais.** O estoque conta vínculos ativos em 31/12. Para vínculos do ano, use `rais-vinculos`.
- **Estabelecimentos de RAIS negativa.** `ind_rais_negativa` marca estabelecimentos que declararam não ter vínculos.
- **Cautela com variáveis recentes ou muito desagregadas.** A Nota Técnica MTPS 088/12 avisa que Indicador de Pessoa com Deficiência, Tipo de Deficiência, Subclasse de atividade econômica, Ocupação e Raça/Cor devem ser usadas com cautela: algumas são recentes e, no nível de desagregação fino, podem ter inconsistências; em nível agregado o uso não fica comprometido.

## Exemplos

Estoque de vínculos ativos por município em 2015 (a coluna é texto):

```python
import duckdb

duckdb.sql("""
    SELECT municipio, sum(CAST(trim(qtd_vinculos_ativos) AS BIGINT)) AS vinculos
    FROM read_parquet('lake/pdet/rais-estabelecimentos/ano=2015/*.parquet')
    GROUP BY municipio ORDER BY vinculos DESC LIMIT 10
""").show()
```

## Referências

- Microdados RAIS e CAGED do PDET (FTP): ftp://ftp.mtps.gov.br/pdet/microdados/
- Comunicado MTPS 192/12 e Nota Técnica MTPS 088/12, na mesma pasta.
- Layouts da RAIS estabelecimento (`RAIS_estabelecimento_layout*.xls`), na pasta de documentação do FTP.
