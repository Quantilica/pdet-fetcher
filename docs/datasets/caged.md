---
dataset:
  id: "caged"
  fonte: "pdet"
  titulo: "CAGED estatístico (microdados, 2007 a 2019)"
  resumo: "Microdados mensais do CAGED (admissões e desligamentos celetistas) de janeiro de 2007 a dezembro de 2019, não identificados."
  orgao: "Ministério do Trabalho e Emprego (MTE), Programa de Disseminação das Estatísticas do Trabalho (PDET)"
  pagina_oficial: "ftp://ftp.mtps.gov.br/pdet/microdados/CAGED/"
  licenca: "Não informada pela fonte. O Comunicado MTPS 192/12 e a Nota Técnica MTPS 088/12 (ftp://ftp.mtps.gov.br/pdet/microdados/) descrevem os microdados como não identificados e não declaram licença nem termo de uso"
  periodicidade: "mensal; série encerrada em 2019-12, substituída pelo Novo CAGED em 2020"
  cobertura: {inicio: "2007-01", fim: "2019-12"}
  unidade: "movimentação (admissão ou desligamento) de um trabalhador celetista em um mês"
  granularidade: {espacial: "município do estabelecimento", temporal: "mês"}
  formato_bruto: "7z com um TXT por mês (CAGEDEST_MMAAAA.txt), latin-1, separador ponto e vírgula"
  lake: {estado: convertido, particoes: [ano, mes], chave: [], colunas: 42}
  unidades_de_medida:
    valor_salario_mensal: "R$"
    saldo_movimentacao: "movimentações (+1 admissão, -1 desligamento)"
    tempo_emprego: "meses"
    quantidade_horas_contratuais: "horas por semana"
  dados_pessoais:
  - coluna: "sexo"
    categoria: "sexo"
  - coluna: "codigo_raca_cor"
    categoria: "raça/cor"
  - coluna: "idade"
    categoria: "idade"
  - coluna: "indicador_pessoa_deficiencia"
    categoria: "saúde (deficiência); idem codigo_tipo_deficiencia"
  - coluna: "codigo_grau_instrucao"
    categoria: "escolaridade"
  - coluna: "codigo_cbo_2002"
    categoria: "ocupação"
  - coluna: "valor_salario_mensal"
    categoria: "renda individual"
  - coluna: "codigo_municipio_ibge_6"
    categoria: "localização (município do estabelecimento); idem codigo_uf e as colunas de bairro, distrito e região"
  - coluna: "tempo_emprego"
    categoria: "dados do vínculo (tempo de emprego, competência de admissão ou desligamento)"
  eras:
  - {desde: "2008-01", mudanca: "entra a classe CNAE convertida (CNAE 1.0 a partir da CNAE 2.0)"}
  - {desde: "2017-11", mudanca: "indicadores de trabalho parcial e intermitente passam a existir, preenchidos desde 2018-05 (com retroação a 2017-11)"}
  revisado_em: "2026-11-10"
  versao_fetcher: "0.8.3"
---

# CAGED estatístico (microdados, 2007 a 2019)

## Resumo

O CAGED (Cadastro Geral de Empregados e Desempregados) registra cada admissão e desligamento de trabalhadores sob o regime da CLT, declarados pelos estabelecimentos. Esta é a série "estatística" que o MTE divulgou até dezembro de 2019; em 2020 foi substituída pelo Novo CAGED (datasets `novo-caged-*`), com outra metodologia, e as duas séries não são comparáveis diretamente.

São microdados individuais, mas a fonte os classifica como não identificados: não há nome, CPF nem PIS. As colunas abaixo descrevem pessoas e, combinadas, podem permitir reidentificação; trate como dado pessoal. Este repositório não reproduz valores individuais.

## Ficha técnica

<!-- gerado:ficha -->

| Campo | Valor |
|---|---|
| Dataset | `pdet/caged` |
| Órgão | Ministério do Trabalho e Emprego (MTE), Programa de Disseminação das Estatísticas do Trabalho (PDET) |
| Página oficial | ftp://ftp.mtps.gov.br/pdet/microdados/CAGED/ |
| Licença | Não informada pela fonte. O Comunicado MTPS 192/12 e a Nota Técnica MTPS 088/12 (ftp://ftp.mtps.gov.br/pdet/microdados/) descrevem os microdados como não identificados e não declaram licença nem termo de uso |
| Periodicidade | mensal; série encerrada em 2019-12, substituída pelo Novo CAGED em 2020 |
| Cobertura | 2007-01 a 2019-12 |
| Unidade (uma linha) | movimentação (admissão ou desligamento) de um trabalhador celetista em um mês |
| Granularidade | espacial: município do estabelecimento; temporal: mês |
| Formato bruto | 7z com um TXT por mês (CAGEDEST_MMAAAA.txt), latin-1, separador ponto e vírgula |
| Estado no lake | convertido |
| Partições | `ano`, `mes` |
| Chave | — |
| Colunas | 42 |
| Unidades de medida | `valor_salario_mensal`: R$; `saldo_movimentacao`: movimentações (+1 admissão, -1 desligamento); `tempo_emprego`: meses; `quantidade_horas_contratuais`: horas por semana |
| Dados pessoais | `sexo` (sexo); `codigo_raca_cor` (raça/cor); `idade` (idade); `indicador_pessoa_deficiencia` (saúde (deficiência); idem codigo_tipo_deficiencia); `codigo_grau_instrucao` (escolaridade); `codigo_cbo_2002` (ocupação); `valor_salario_mensal` (renda individual); `codigo_municipio_ibge_6` (localização (município do estabelecimento); idem codigo_uf e as colunas de bairro, distrito e região); `tempo_emprego` (dados do vínculo (tempo de emprego, competência de admissão ou desligamento)) |
| Eras | 2008-01: entra a classe CNAE convertida (CNAE 1.0 a partir da CNAE 2.0); 2017-11: indicadores de trabalho parcial e intermitente passam a existir, preenchidos desde 2018-05 (com retroação a 2017-11) |
| Revisado em | 2026-11-10 |
| Versão do fetcher | 0.8.3 |

## Origem e coleta

- O fetcher baixa os arquivos mensais do FTP do PDET (`ftp://ftp.mtps.gov.br/pdet/microdados/CAGED/`) e guarda em `caged/<ano>/caged_AAAAMM@AAAAMMDD.7z`. O lake converte a versão mais recente de cada mês.
- Conferido no bruto em 2026-11-10: 156 arquivos, de 2007-01 a 2019-12, sem lacuna, uma versão cada.
- O layout oficial é `CAGEDEST_layout_Atualizado.xls` (atualizado em 2018-06-21), na pasta de documentação do FTP.

## Conteúdo

- Uma linha por movimentação (admissão ou desligamento). Amostra convertida: 2007-01 (2.182.618 linhas, saldo +105.468) e 2019-12 (2.289.007 linhas, saldo -307.311).
- Cobertura nominal: 2007-01 a 2019-12 (156 meses seguidos). O PDET anuncia microdados do CAGED estatístico desde janeiro de 2009 no comunicado MTPS 192/12 (de 2012); a pasta tem 2007 em diante.
- Conferência de linhas: 2007-01: 2.182.618 e 2019-12: 2.289.007, iguais às linhas do TXT menos o cabeçalho.
- As séries `caged-ajustes` trazem as declarações fora do prazo; o saldo "com ajuste" soma as duas.

## Variáveis

Os nomes vêm do cabeçalho do TXT, normalizado. Rótulos de código: layout oficial do CAGED estatístico. A coluna Período mostra em quais dos 2 meses amostrados (2007, 2019) a coluna existe. Todas as colunas são texto.

| Coluna no lake | Na fonte | Tipo | Descrição | Unidade / códigos | Período |
|---|---|---|---|---|---|
| `admitidos_desligados` | `Admitidos/Desligados` | texto | Código indicador de admissão (01) ou desligamento (02). | — | — |
| `competencia_declarada` | `Competência Declarada` | data | Primeiro dia do mês da competência declarada (origem AAAAMM). | — | — |
| `codigo_municipio_ibge_6` | `Município` | texto | Código do município segundo o IBGE sem o dígito verificador (6 dígitos). | — | — |
| `ano_declarado` | `Ano Declarado` | inteiro | Ano de referência da declaração. | — | — |
| `codigo_cbo_2002` | `CBO 2002 Ocupação` | texto | Código da ocupação segundo a CBO 2002 (6 dígitos). | — | — |
| `codigo_cnae_1_classe` | `CNAE 1.0 Classe` | texto | Código da classe de atividade econômica na CNAE 1.0 (5 dígitos). | — | — |
| `codigo_cnae_2_classe` | `CNAE 2.0 Classe` | texto | Código da classe de atividade econômica na CNAE 2.0 (5 dígitos). | — | — |
| `codigo_cnae_2_subclasse` | `CNAE 2.0 Subclas` | texto | Código da subclasse de atividade econômica na CNAE 2.0 (7 dígitos). | — | — |
| `codigo_faixa_empregos_inicio_janeiro` | `Faixa Empr Início Jan` | texto | Código da faixa de tamanho do estabelecimento em janeiro. | — | — |
| `codigo_grau_instrucao` | `Grau Instrução` | texto | Código do grau de instrução do trabalhador. | — | — |
| `quantidade_horas_contratuais` | `Qtd Hora Contrat` | inteiro | Quantidade de horas contratuais semanais. | horas/semana | — |
| `codigo_subsetor_ibge` | `IBGE Subsetor` | texto | Código do subsetor econômico segundo o IBGE. | — | — |
| `idade` | `Idade` | inteiro | Idade do trabalhador em anos. | anos | — |
| `indicador_aprendiz` | `Ind Aprendiz` | lógico | Indicador de vínculo de aprendiz (1 verdadeiro, 0 falso). | — | — |
| `indicador_pessoa_deficiencia` | `Ind Portador Defic` | lógico | Indicador de pessoa com deficiência ou reabilitada (1 verdadeiro, 0 falso). | — | — |
| `codigo_raca_cor` | `Raça Cor` | texto | Código de raça ou cor do trabalhador. | — | — |
| `valor_salario_mensal` | `Salário Mensal` | decimal | Salário mensal declarado em reais. | R$ | — |
| `saldo_movimentacao` | `Saldo Mov` | inteiro | Saldo da movimentação (+1 admissão, -1 desligamento). | movimentações | — |
| `sexo` | `Sexo` | texto | Código do sexo do trabalhador (1 masculino, 2 feminino, -1 ignorado). | — | — |
| `tempo_emprego` | `Tempo Emprego` | número | Tempo de emprego do trabalhador em meses. | meses | — |
| `codigo_tipo_estabelecimento` | `Tipo Estab` | texto | Código do tipo de estabelecimento (1 CNPJ, 3 CEI, 9 não identificado, -1 ignorado). | — | — |
| `codigo_tipo_deficiencia` | `Tipo Defic` | texto | Código do tipo de deficiência do trabalhador. | — | — |
| `codigo_tipo_movimentacao` | `Tipo Mov Desagregado` | texto | Código do tipo de movimentação desagregado. | — | — |
| `codigo_uf` | `UF` | texto | Código IBGE da unidade da federação do estabelecimento (2 dígitos). | — | — |
| `codigo_bairro_sp` | `Bairros SP` | texto | Código do bairro no município de São Paulo ({ñ class} quando fora do recorte). | — | — |
| `codigo_bairro_fortaleza` | `Bairros Fortaleza` | texto | Código do bairro no município de Fortaleza ({ñ class} quando fora do recorte). | — | — |
| `codigo_bairro_rj` | `Bairros RJ` | texto | Código do bairro no município do Rio de Janeiro ({ñ class} quando fora do recorte). | — | — |
| `codigo_distrito_sp` | `Distritos SP` | texto | Código do distrito no município de São Paulo ({ñ class} quando fora do recorte). | — | — |
| `codigo_regiao_adm_df` | `Regiões Adm DF` | texto | Código da região administrativa do Distrito Federal ({ñ class} quando fora do recorte). | — | — |
| `codigo_mesorregiao` | `Mesorregião` | texto | Código da mesorregião geográfica segundo o IBGE. | — | — |
| `codigo_microrregiao` | `Microrregião` | texto | Código da microrregião geográfica segundo o IBGE. | — | — |
| `codigo_regiao_adm_rj` | `Região Adm RJ` | texto | Código da região administrativa do estado do Rio de Janeiro. | — | — |
| `codigo_regiao_adm_sp` | `Região Adm SP` | texto | Código da região administrativa do estado de São Paulo. | — | — |
| `codigo_regiao_corede` | `Região Corede` | texto | Código da região COREDE no Rio Grande do Sul. | — | — |
| `codigo_regiao_corede_04` | `Região Corede 04` | texto | Código da região COREDE 2004 no Rio Grande do Sul. | — | — |
| `codigo_regiao_gov_sp` | `Região Gov SP` | texto | Código da região de governo do estado de São Paulo. | — | — |
| `codigo_regiao_senac_pr` | `Região Senac PR` | texto | Código da região Senac no Paraná. | — | — |
| `codigo_regiao_senai_pr` | `Região Senai PR` | texto | Código da região Senai no Paraná. | — | — |
| `codigo_regiao_senai_sp` | `Região Senai SP` | texto | Código da região Senai em São Paulo. | — | — |
| `codigo_sub_regiao_senai_pr` | `Sub-Região Senai PR` | texto | Código da sub-região Senai no Paraná. | — | — |
| `indicador_trabalho_parcial` | `Ind Trab Parcial` | lógico | Indicador de contrato de trabalho parcial (1 verdadeiro, 0 falso). | — | — |
| `indicador_trabalho_intermitente` | `Ind Trab Intermitente` | lógico | Indicador de contrato de trabalho intermitente (1 verdadeiro, 0 falso). | — | — |

## No lake

- Dataset `pdet/caged`, particionado por `ano` e `mes`: `ano=2019/mes=12/caged_201912.parquet`. Um Parquet por mês; `ano` é inteiro e `mes` é texto com zero à esquerda.
- A partição vem do nome do arquivo (`caged_201912@…7z`).
- O conversor extrai o TXT com `7z`, lê com DuckDB (latin-1, `;`) e aplica o contrato empacotado (`contratos/caged.columns.toml`, `schema_version = 2`): `competencia_declarada` em `date32[day]`, `valor_salario_mensal` em `decimal128(18, 2)`, `tempo_emprego` em `float64` (sentinela `"******"` vira nulo), inteiros e indicadores `0`/`1` em `bool`, mantendo códigos como `string`. Exige `codigo_municipio_ibge_6` e `sexo`.
- Chave: não há. Nulos: as colunas que não existem em um mês aparecem vazias na união dos arquivos (`ind_trab_parcial` e `ind_trab_intermitente` em 2007); nas demais colunas não há vazios na amostra.
- Linhas: iguais às do TXT menos o cabeçalho nos dois meses amostrados.

## Cuidados de uso

- **Tipos no lake.** O conversor aplica `schema_version = 2` (datas, decimais, inteiros e booleanos tipados); códigos permanecem `string`.
- **Saldo em formatos diferentes.** `saldo_mov` aparece como `000001` e `-00001` em 2007-01 e como `01` e `-1` em 2019-12 (conferido em 2026-11-10); o lake já os converte para inteiro em `saldo_movimentacao`. O saldo de 2019-12 é -307.311 e o de 2007-01 é +105.468.
- **Valores ignorados.** Os campos usam `-1`, `{ñ` e `0` para ignorado ou não informado; `tipo_defic` de 2007-01 é `{ñ` em todas as linhas. Trate antes de agregar.
- **Declarações fora do prazo ficam em outro dataset.** O saldo do mês aqui não inclui os ajustes (`caged-ajustes`).
- **Descontinuidade em 2020.** A série vai até 2019-12; o Novo CAGED começa em 2020-01 com outra metodologia (eSocial e imputação) e não é comparável direto.
- **Dois níveis de região.** `codigo_uf` (código IBGE de 2 dígitos) e `codigo_municipio_ibge_6` (6 dígitos) estão em colunas separadas, apesar de o layout oficial intitular o campo `UF` como município.
- **Colunas regionais por estado.** `regiao_senai_pr`, `regiao_corede` e similares são recortes de um estado; fora dele a fonte grava o marcador `{ñ` ou `{ñ c` (o “{ñ class}” do layout, truncado), que significa não classificado. Em 2019-12, `regiao_senai_pr` é `{ñ` em 2.116.676 de 2.289.007 linhas.
- **Cautela com variáveis recentes ou muito desagregadas.** A Nota Técnica MTPS 088/12 avisa que Indicador de Pessoa com Deficiência, Tipo de Deficiência, Subclasse de atividade econômica, Ocupação e Raça/Cor devem ser usadas com cautela: algumas são recentes e, no nível de desagregação fino, podem ter inconsistências; em nível agregado o uso não fica comprometido.
- **Dado pessoal.** Veja o inventário no cabeçalho.

## Exemplos

Saldo (admissões menos desligamentos) por UF em dezembro de 2019 (o lake já traz o saldo como inteiro):

```python
import duckdb

duckdb.sql("""
    SELECT codigo_uf, sum(saldo_movimentacao) AS saldo
    FROM read_parquet('lake/pdet/caged/ano=2019/mes=12/*.parquet')
    GROUP BY codigo_uf ORDER BY saldo
""").show()
```

## Referências

- Microdados do PDET (FTP): ftp://ftp.mtps.gov.br/pdet/microdados/
- Comunicado MTPS 192/12 e Nota Técnica MTPS 088/12, na mesma pasta.
- Layout `CAGEDEST_layout_Atualizado.xls`, na pasta de documentação do FTP.
