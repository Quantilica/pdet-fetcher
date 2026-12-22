---
dataset:
  id: "rais-vinculos"
  fonte: "pdet"
  titulo: "RAIS - vínculos (microdados)"
  resumo: "Microdados anuais da RAIS por vínculo empregatício, não identificados, de 1985 em diante."
  orgao: "Ministério do Trabalho e Emprego (MTE), Programa de Disseminação das Estatísticas do Trabalho (PDET)"
  pagina_oficial: "ftp://ftp.mtps.gov.br/pdet/microdados/RAIS/"
  licenca: "Não informada pela fonte. O Comunicado MTPS 192/12 e a Nota Técnica MTPS 088/12 (ftp://ftp.mtps.gov.br/pdet/microdados/) descrevem os microdados como não identificados e não declaram licença nem termo de uso"
  periodicidade: "anual (o ano-base é publicado no ano seguinte, com republicações)"
  cobertura: {inicio: "1985", fim: "2025"}
  unidade: "vínculo empregatício declarado na RAIS no ano-base"
  granularidade: {espacial: "município do estabelecimento (e, a partir de 2002, do local de trabalho)", temporal: "ano"}
  formato_bruto: "7z com um TXT por UF (1985 a 2017) ou por macrorregião (2018 em diante); latin-1, separador ponto e vírgula; republicações de 2023 em diante em CSV com vírgula, aspas e extensão .COMT"
  lake: {estado: parcial, particoes: [ano, regiao], chave: [], colunas: 79, falta: "A macrorregião `ni` (não identificada) de 2022 a 2025 (4 arquivos) e a UF `sp` de 1986 (arquivo republicado em novembro de 2026) ainda não foram convertidas."}
  unidades_de_medida:
    valor_remuneracao_dezembro_sm: "salários mínimos"
    valor_remuneracao_media_sm: "salários mínimos"
    valor_remuneracao_dezembro_nominal: "R$"
    valor_remuneracao_media_nominal: "R$"
    valor_salario_contratual: "R$"
    tempo_emprego: "meses"
    quantidade_horas_contratadas: "horas por semana"
    quantidade_dias_afastamento: "dias"
    valor_remuneracao_janeiro_cc: "R$ (idem os demais meses, sufixos cc e sc)"
  dados_pessoais:
  - coluna: "codigo_sexo"
    categoria: "sexo"
  - coluna: "codigo_raca_cor"
    categoria: "raça/cor"
  - coluna: "idade"
    categoria: "idade"
  - coluna: "codigo_faixa_etaria"
    categoria: "idade (faixa)"
  - coluna: "codigo_nacionalidade"
    categoria: "nacionalidade"
  - coluna: "codigo_ano_chegada_brasil"
    categoria: "origem (ano de chegada ao Brasil)"
  - coluna: "indicador_portador_deficiencia"
    categoria: "saúde (deficiência)"
  - coluna: "codigo_tipo_deficiencia"
    categoria: "saúde (tipo de deficiência)"
  - coluna: "codigo_causa_afastamento_1"
    categoria: "saúde/afastamento (acidente, doença, licença); idem causa_afastamento_2 e 3 e qtd_dias_afastamento"
  - coluna: "codigo_grau_instrucao_1985_2005"
    categoria: "escolaridade; idem escolaridade_apos_2005"
  - coluna: "codigo_cbo_ocupacao"
    categoria: "ocupação; idem cbo_94_ocupacao e cbo_ocupacao_2002"
  - coluna: "valor_remuneracao_dezembro_nominal"
    categoria: "renda individual; idem vl_remun_media_nom, as colunas _sm, vl_salario_contratual e vl_rem_<mês>_cc/_sc"
  - coluna: "codigo_mes_admissao"
    categoria: "datas do vínculo (mês de admissão e de desligamento, tempo de emprego)"
  - coluna: "codigo_municipio_ibge_6"
    categoria: "localização (município do estabelecimento); idem mun_trab, bairros_*, distritos_sp e regioes_adm_df"
  eras:
  - {desde: "1994-01", mudanca: "entram horas contratuais, idade, natureza jurídica do estabelecimento, tipo de admissão e CBO/CNAE de 1994/1995"}
  - {desde: "1996-01", mudanca: "entram bairros de Fortaleza e do Rio de Janeiro e regiões administrativas do DF"}
  - {desde: "1999-01", mudanca: "entram remunerações nominais em R$ e indicador de CEI vinculado"}
  - {desde: "2002-01", mudanca: "entram causas e dias de afastamento e município de trabalho"}
  - {desde: "2004-01", mudanca: "entra a CNAE 2.0 (classe e subclasse)"}
  - {desde: "2006-01", mudanca: "entram escolaridade pós-2005 e raça/cor"}
  - {desde: "2007-01", mudanca: "entram indicador e tipo de deficiência"}
  - {desde: "2015-01", mudanca: "entram as remunerações mensais de janeiro a novembro"}
  - {desde: "2017-01", mudanca: "entram os indicadores de trabalho parcial e intermitente"}
  - {desde: "2018-01", mudanca: "arquivos passam de UF para macrorregião (norte, nordeste, mgesrj, sp, sul, centrooeste)"}
  - {desde: "2022-01", mudanca: "entra a macrorregião ni (não identificado)"}
  - {desde: "2023-01", mudanca: "republicações em CSV com vírgula, aspas, extensão .COMT e outros nomes de coluna; o conversor as lê e o esquema traz os nomes novos (ver Conteúdo)"}
  revisado_em: "2026-12-09"
  versao_fetcher: "0.12.2"
---

# RAIS - vínculos (microdados)

## Resumo

A RAIS (Relação Anual de Informações Sociais) é o registro administrativo anual de todos os vínculos formais de emprego declarados pelos estabelecimentos. Os microdados do PDET trazem um registro por vínculo, com o perfil do trabalhador (sexo, idade, raça/cor, escolaridade, nacionalidade), o vínculo (tipo, admissão, desligamento, remuneração, ocupação) e o estabelecimento (atividade econômica, tamanho, município).

São microdados individuais, mas a fonte os classifica como não identificados: não há nome, CPF nem PIS. As colunas abaixo descrevem pessoas e, combinadas, podem permitir reidentificação; trate como dado pessoal. Este repositório não reproduz valores individuais.

## Ficha técnica

<!-- gerado:ficha -->

| Campo | Valor |
|---|---|
| Dataset | `pdet/rais-vinculos` |
| Órgão | Ministério do Trabalho e Emprego (MTE), Programa de Disseminação das Estatísticas do Trabalho (PDET) |
| Página oficial | ftp://ftp.mtps.gov.br/pdet/microdados/RAIS/ |
| Licença | Não informada pela fonte. O Comunicado MTPS 192/12 e a Nota Técnica MTPS 088/12 (ftp://ftp.mtps.gov.br/pdet/microdados/) descrevem os microdados como não identificados e não declaram licença nem termo de uso |
| Periodicidade | anual (o ano-base é publicado no ano seguinte, com republicações) |
| Cobertura | 1985 a 2025 |
| Unidade (uma linha) | vínculo empregatício declarado na RAIS no ano-base |
| Granularidade | espacial: município do estabelecimento (e, a partir de 2002, do local de trabalho); temporal: ano |
| Formato bruto | 7z com um TXT por UF (1985 a 2017) ou por macrorregião (2018 em diante); latin-1, separador ponto e vírgula; republicações de 2023 em diante em CSV com vírgula, aspas e extensão .COMT |
| Estado no lake | parcial |
| Partições | `ano`, `regiao` |
| Chave | — |
| Colunas | 79 |
| Unidades de medida | `valor_remuneracao_dezembro_sm`: salários mínimos; `valor_remuneracao_media_sm`: salários mínimos; `valor_remuneracao_dezembro_nominal`: R$; `valor_remuneracao_media_nominal`: R$; `valor_salario_contratual`: R$; `tempo_emprego`: meses; `quantidade_horas_contratadas`: horas por semana; `quantidade_dias_afastamento`: dias; `valor_remuneracao_janeiro_cc`: R$ (idem os demais meses, sufixos cc e sc) |
| Dados pessoais | `codigo_sexo` (sexo); `codigo_raca_cor` (raça/cor); `idade` (idade); `codigo_faixa_etaria` (idade (faixa)); `codigo_nacionalidade` (nacionalidade); `codigo_ano_chegada_brasil` (origem (ano de chegada ao Brasil)); `indicador_portador_deficiencia` (saúde (deficiência)); `codigo_tipo_deficiencia` (saúde (tipo de deficiência)); `codigo_causa_afastamento_1` (saúde/afastamento (acidente, doença, licença); idem codigo_causa_afastamento_2 e 3 e quantidade_dias_afastamento); `codigo_grau_instrucao_1985_2005` (escolaridade; idem codigo_escolaridade_apos_2005); `codigo_cbo_ocupacao` (ocupação; idem codigo_cbo_94 e codigo_cbo_2002); `valor_remuneracao_dezembro_nominal` (renda individual; idem valor_remuneracao_media_nominal, as colunas _sm, valor_salario_contratual e valor_remuneracao_<mês>_cc/_sc); `codigo_mes_admissao` (datas do vínculo (mês de admissão e de desligamento, tempo de emprego)); `codigo_municipio_ibge_6` (localização (município do estabelecimento); idem codigo_municipio_trabalho_ibge_6, codigo_bairro_*, codigo_distrito_sp e codigo_regiao_adm_df) |
| Eras | 1994-01: entram horas contratuais, idade, natureza jurídica do estabelecimento, tipo de admissão e CBO/CNAE de 1994/1995; 1996-01: entram bairros de Fortaleza e do Rio de Janeiro e regiões administrativas do DF; 1999-01: entram remunerações nominais em R$ e indicador de CEI vinculado; 2002-01: entram causas e dias de afastamento e município de trabalho; 2004-01: entra a CNAE 2.0 (classe e subclasse); 2006-01: entram escolaridade pós-2005 e raça/cor; 2007-01: entram indicador e tipo de deficiência; 2015-01: entram as remunerações mensais de janeiro a novembro; 2017-01: entram os indicadores de trabalho parcial e intermitente; 2018-01: arquivos passam de UF para macrorregião (norte, nordeste, mgesrj, sp, sul, centrooeste); 2022-01: entra a macrorregião ni (não identificado); 2023-01: republicações em CSV com vírgula, aspas, extensão .COMT e outros nomes de coluna; o conversor as lê e o esquema traz os nomes novos (ver Conteúdo) |
| Revisado em | 2026-12-09 |
| Versão do fetcher | 0.12.2 |

## Origem e coleta

- O fetcher baixa os arquivos do FTP do PDET (`ftp://ftp.mtps.gov.br/pdet/microdados/RAIS/`), pasta de microdados de vínculos, e guarda cada um sem alteração em `rais-vinculos/<ano>/rais-vinculos_<ano>[-<região>]@AAAAMMDD.7z`. Antes de 2018 o arquivo é por UF (`-ac`, `-sp`…); de 2018 em diante é por macrorregião (`-norte`, `-nordeste`, `-mgesrj`, `-sp`, `-sul`, `-centrooeste`, e `-ni` desde 2022). Há ainda um arquivo sem região em 1985 a 1997 (`IGNORANDOS<ano>.txt`, vínculos de UF ignorada).
- Quando a fonte republica um arquivo, o carimbo `@AAAAMMDD` muda e o lake converte só o mais novo (conferido no bruto em 2026-12-09: 950 arquivos de dados, uma versão por chave; a chave `rais-vinculos_1986-sp` teve duas versões, de 2026-04-24 e 2026-11-05, e só a mais nova ficou).
- O fetcher guarda também a documentação (layouts em XLS por período). O dicionário oficial por ano está nos arquivos `RAIS_vinculos_layout*.xls` da pasta de documentação do FTP.

## Conteúdo

- Unidade: um vínculo declarado no ano-base. O indicador `vinculo_ativo_31_12` separa os vínculos ativos no fim do ano dos já encerrados.
- Cobertura nominal (listagem do bruto, conferido em 2026-12-09): ano-base de 1985 a 2025; 950 arquivos. 1985 a 1997 têm arquivo por UF (25 a 27 UFs por ano, pois o Tocantins só aparece a partir de 1989 e o Maranhão a partir de 1986) e um de UF ignorada; 1998 a 2017, 27 UFs; 2018 a 2021, 6 macrorregiões; 2022 a 2025, 7 (com `ni`).
- Lake (conferido em 2026-12-09): 945 arquivos Parquet, cerca de 2,15 bilhões de linhas, 97 colunas, de 1985 a 2025. De 2018 a 2021 há as 6 macrorregiões, e de 2022 a 2025 as 6 macrorregiões com dados, sem a `ni`. Os anos de 1985 a 1997 têm também o arquivo de UF ignorada.
- Conferência de linhas: nos 16 anos que o autor abriu uma a uma (1985, 1994, 1996, 1998, 1999, 2001, 2002, 2003, 2004, 2006, 2007, 2015, 2016, 2017, 2018 e 2022) o número de linhas do lake é o de linhas do TXT menos o cabeçalho (por exemplo `rais-vinculos_2018-norte`: 3.682.332 linhas). Para os demais anos o número de linhas do Parquet vem do rodapé do arquivo, sem recontagem no bruto.
- **2023 a 2025.** O dado das republicações está num arquivo com extensão `.COMT` (por exemplo `RAIS_VINC_PUB_NI.COMT`). O conversor o lê (a partir do `quantilica-analytics` 0.11.2; antes recusava o arquivo com "contains no data files"). O lake tem 2023, 2024 e 2025 em seis macrorregiões (`centrooeste`, `mgesrj`, `nordeste`, `norte`, `sp` e `sul`), com 62 colunas por arquivo (2022 tem 60). Cinco desses arquivos foram conferidos contra o bruto: `2023-ni` (2.400 linhas), `2024-ni` (16.544), `2025-ni` (6.208), `2023-centrooeste` (8.247.439) e `2025-norte` (5.645.037); o número de linhas do Parquet é igual ao do arquivo menos o cabeçalho (as conversões dos arquivos `ni` feitas para a conferência não fazem parte do lake).
- **O que falta converter.** A macrorregião `ni` (não identificada) de 2022, 2023, 2024 e 2025: os quatro arquivos existem no bruto (de 63 KB a 597 KB cada) e ainda não têm Parquet; por isso o estado do dataset é `parcial`. Falta também `rais-vinculos_1986-sp`, cuja versão de 2026-11-05 (republicação) ainda não foi convertida: o lake tem as outras 25 partições de 1986.
- Eras do layout (datas por ano-base, conferidas nos layouts oficiais e nos arquivos abertos): ver a lista `eras` do cabeçalho.

## Variáveis

O conversor aplica o contrato de colunas empacotado (`contract_version = 2`), unificando os nomes equivalentes entre layouts históricos e as republicações de 2023 em diante. As 79 colunas do esquema estão descritas abaixo:

| Coluna no lake | Na fonte | Tipo | Descrição | Unidade / códigos |
|---|---|---|---|---|
| `codigo_bairro_sp` | Bairros SP / Bairros SP - Código | texto | Código do bairro no município de São Paulo. | — |
| `codigo_bairro_fortaleza` | Bairros Fortaleza / Bairros Fortaleza - Código | texto | Código do bairro no município de Fortaleza. | — |
| `codigo_bairro_rj` | Bairros RJ / Bairros RJ - Código | texto | Código do bairro no município do Rio de Janeiro. | — |
| `codigo_distrito_sp` | Distritos SP / Distritos SP - Código | texto | Código do distrito no município de São Paulo. | — |
| `codigo_regiao_adm_df` | Regiões Adm DF / Região Adm DF - Código / Região Adm DF | texto | Código da região administrativa do Distrito Federal. | — |
| `codigo_municipio_ibge_6` | Município / Município - Código | texto | Código do município do estabelecimento segundo o IBGE sem o dígito verificador (6 dígitos). | — |
| `codigo_municipio_trabalho_ibge_6` | Mun Trab / Município Trab - Código / Município Trab | texto | Código do município do local de trabalho segundo o IBGE sem o dígito verificador (6 dígitos). | — |
| `codigo_cbo_ocupacao` | CBO Ocupação | texto | Código da ocupação segundo a CBO (layout de 1985 a 1993). | — |
| `codigo_cbo_94` | CBO 94 Ocupação | texto | Código da ocupação segundo a CBO 1994. | — |
| `codigo_cbo_2002` | CBO Ocupação 2002 / CBO 2002 Ocupação - Código / CBO 2002 Ocupação | texto | Código da ocupação segundo a CBO 2002 (6 dígitos). | — |
| `codigo_cnae_95_classe` | CNAE 95 Classe / CNAE 95 Classe - Código | texto | Código da classe de atividade econômica na CNAE 95 (5 dígitos). | — |
| `codigo_cnae_2_classe` | CNAE 2.0 Classe / CNAE 2.0 Classe - Código | texto | Código da classe de atividade econômica na CNAE 2.0 (5 dígitos). | — |
| `codigo_cnae_2_subclasse` | CNAE 2.0 Subclasse / CNAE 2.0 Subclasse - Codigo | texto | Código da subclasse de atividade econômica na CNAE 2.0 (7 dígitos). | — |
| `codigo_subatividade_ibge` | IBGE Subatividade | texto | Código da subatividade econômica segundo o IBGE (layouts 1985 a 1993). | — |
| `codigo_subsetor_ibge` | IBGE Subsetor / IBGE Subsetor - Código | texto | Código do subsetor econômico segundo o IBGE. | — |
| `codigo_natureza_juridica` | Natureza Jurídica / Natureza Jurídica - Código | texto | Código da natureza jurídica do estabelecimento (4 dígitos). | — |
| `codigo_tamanho_estabelecimento` | Tamanho Estabelecimento / Tamanho Estabelecimento - Código | texto | Código da faixa de tamanho do estabelecimento pelo número de vínculos ativos em 31/12. | — |
| `codigo_tipo_estabelecimento` | Tipo Estab / Tipo Estabelecimento - Código / Tipo Estabelecimento | texto | Código do tipo de estabelecimento (1 CNPJ, 3 CEI, 5 CAEPF, 6 CNO, 9 não identificado). | — |
| `nome_tipo_estabelecimento` | Tipo Estab_1 / Tipo Estabelecimento - Nome | texto | Descrição do tipo de estabelecimento. | — |
| `indicador_cei_vinculado` | Ind CEI Vinculado / Ind CEI Vinculado - Código | lógico | Indicador de CEI vinculado ao estabelecimento (1 verdadeiro, 0 falso). | — |
| `indicador_participante_simples` | Ind Simples / Ind Estabelecimento Participante SIMPLES - Código / Ind Estabelecimento Participante SIMPLES | lógico | Indicador de estabelecimento optante pelo Simples Nacional (1 verdadeiro, 0 falso). | — |
| `codigo_sexo` | Sexo Trabalhador / Sexo - Código / Sexo | texto | Código do sexo do trabalhador (1 masculino, 2 feminino, -1 ignorado). | — |
| `codigo_raca_cor` | Raça Cor / Raça Cor - Código | texto | Código da raça ou cor do trabalhador. | — |
| `codigo_nacionalidade` | Nacionalidade / Nacionalidade - Código | texto | Código da nacionalidade do trabalhador. | — |
| `codigo_ano_chegada_brasil` | Ano Chegada Brasil | texto | Ano de chegada ao Brasil declarado pelo trabalhador (preservado como texto; 0000 indica não aplicável e republicações recentes usam 1198). | — |
| `idade` | Idade | inteiro | Idade do trabalhador em anos. | anos |
| `codigo_faixa_etaria` | Faixa Etária / Faixa Etária - Código | texto | Código da faixa etária do trabalhador. | — |
| `codigo_grau_instrucao_1985_2005` | Grau Instrução 2005-1985 | texto | Código do grau de instrução do trabalhador (layouts 1985 a 2005). | — |
| `codigo_escolaridade_apos_2005` | Escolaridade após 2005 / Escolaridade Após 2005 - Código / Escolaridade Após 2005 | texto | Código da escolaridade do trabalhador (layouts a partir de 2006). | — |
| `indicador_portador_deficiencia` | Ind Portador Defic / Ind Portador Defic - Código | lógico | Indicador de trabalhador com deficiência (1 verdadeiro, 0 falso). | — |
| `codigo_tipo_deficiencia` | Tipo Defic / Tipo Deficiência - Código / Tipo Deficiência | texto | Código do tipo de deficiência do trabalhador. | — |
| `indicador_vinculo_ativo_31_12` | Vínculo Ativo 31/12 / Ind Vínculo Ativo 31/12 - Código / Ind Vínculo Ativo 31/12 | lógico | Indicador de vínculo empregatício ativo em 31 de dezembro (1 verdadeiro, 0 falso). | — |
| `indicador_trabalho_intermitente` | Ind Trab Intermitente / Ind Trabalho Intermitente - Código / Ind Trabalho Intermitente | lógico | Indicador de contrato de trabalho intermitente (1 verdadeiro, 0 falso). | — |
| `indicador_trabalho_parcial` | Ind Trab Parcial / Ind Trabalho Parcial - Código / Ind Trabalho Parcial | lógico | Indicador de contrato de trabalho em regime parcial (1 verdadeiro, 0 falso). | — |
| `indicador_vinculo_abandonado` | Ind Vínculo Abandonado - Código / Ind Vínculo Abandonado | lógico | Indicador de vínculo abandonado (1 verdadeiro, 0 falso). | — |
| `codigo_categoria_trabalhador` | Categoria Trabalhador - Código / Categoria Trabalhador | texto | Código da categoria do trabalhador (eSocial). | — |
| `codigo_tipo_vinculo` | Tipo Vínculo / Tipo Vínculo - Código | texto | Código do tipo de vínculo empregatício. | — |
| `codigo_tipo_admissao` | Tipo Admissão / Tipo Admissão Trabalhador - Código / Tipo Admissão Trabalhador | texto | Código do tipo de admissão do trabalhador. | — |
| `codigo_mes_admissao` | Mês Admissão / Mês Admissão - Código | texto | Código do mês de admissão (00 para não admitido no ano, 01 a 12). | — |
| `codigo_mes_desligamento` | Mês Desligamento / Mês Desligamento - Código | texto | Código do mês de desligamento (00 para não desligado no ano, 01 a 12). | — |
| `codigo_motivo_desligamento` | Motivo Desligamento / Motivo Desligamento - Código | texto | Código do motivo do desligamento. | — |
| `codigo_causa_afastamento_1` | Causa Afastamento 1 / Causa Afastamento 1 - Código | texto | Código da primeira causa de afastamento no ano. | — |
| `codigo_causa_afastamento_2` | Causa Afastamento 2 / Causa Afastamento 2 - Código | texto | Código da segunda causa de afastamento no ano. | — |
| `codigo_causa_afastamento_3` | Causa Afastamento 3 / Causa Afastamento 3 - Código | texto | Código da terceira causa de afastamento no ano. | — |
| `quantidade_dias_afastamento` | Qtd Dias Afastamento | inteiro | Quantidade total de dias de afastamento no ano. | dias |
| `quantidade_horas_contratadas` | Qtd Hora Contr | inteiro | Quantidade de horas contratuais por semana. | horas/semana |
| `codigo_faixa_horas_contratadas` | Faixa Hora Contrat / Faixa Hora Contrat - Código | texto | Código da faixa de horas contratuais semanais. | — |
| `tempo_emprego` | Tempo Emprego | decimal | Tempo de emprego do trabalhador no estabelecimento, em meses. | meses |
| `codigo_faixa_tempo_emprego` | Faixa Tempo Emprego / Faixa Tempo Emprego - Código | texto | Código da faixa de tempo de emprego. | — |
| `codigo_faixa_remuneracao_dezembro_sm` | Faixa Remun Dezem (SM) / Faixa Rem Dez (SM) - Código / Faixa Rem Dez (SM) | texto | Código da faixa de remuneração de dezembro em salários mínimos. | — |
| `codigo_faixa_remuneracao_media_sm` | Faixa Remun Média (SM) / Faixa Rem Média (SM) - Código / Faixa Rem Média (SM) | texto | Código da faixa de remuneração média no ano em salários mínimos. | — |
| `valor_remuneracao_dezembro_sm` | Vl Remun Dezembro (SM) / Vl Rem Dezembro (SM) | decimal | Remuneração de dezembro em salários mínimos. | salários mínimos |
| `valor_remuneracao_media_sm` | Vl Remun Média (SM) / Vl Rem Média (SM) | decimal | Remuneração média no ano em salários mínimos. | salários mínimos |
| `valor_remuneracao_dezembro_nominal` | Vl Remun Dezembro Nom / Vl Rem Dezembro Nom | decimal | Remuneração nominal de dezembro em reais. | BRL |
| `valor_remuneracao_media_nominal` | Vl Remun Média Nom / Vl Rem Média Nom | decimal | Remuneração nominal média no ano em reais. | BRL |
| `codigo_tipo_salario` | Tipo Salário | texto | Código do tipo de salário contratual (layout de 2018). | — |
| `valor_salario_contratual` | Vl Salário Contratual | decimal | Valor do salário contratual em reais (layout de 2018). | BRL |
| `valor_remuneracao_janeiro_cc` | Vl Rem Janeiro CC | decimal | Remuneração nominal de janeiro em reais (coluna CC, conforme layout de 2015 a 2019). | BRL |
| `valor_remuneracao_janeiro_sc` | Vl Rem Janeiro SC | decimal | Remuneração nominal de janeiro em reais (coluna SC, conforme layout de 2020 em diante). | BRL |
| `valor_remuneracao_fevereiro_cc` | Vl Rem Fevereiro CC | decimal | Remuneração nominal de fevereiro em reais (coluna CC, conforme layout de 2015 a 2019). | BRL |
| `valor_remuneracao_fevereiro_sc` | Vl Rem Fevereiro SC | decimal | Remuneração nominal de fevereiro em reais (coluna SC, conforme layout de 2020 em diante). | BRL |
| `valor_remuneracao_marco_cc` | Vl Rem Março CC | decimal | Remuneração nominal de março em reais (coluna CC, conforme layout de 2015 a 2019). | BRL |
| `valor_remuneracao_marco_sc` | Vl Rem Março SC | decimal | Remuneração nominal de março em reais (coluna SC, conforme layout de 2020 em diante). | BRL |
| `valor_remuneracao_abril_cc` | Vl Rem Abril CC | decimal | Remuneração nominal de abril em reais (coluna CC, conforme layout de 2015 a 2019). | BRL |
| `valor_remuneracao_abril_sc` | Vl Rem Abril SC | decimal | Remuneração nominal de abril em reais (coluna SC, conforme layout de 2020 em diante). | BRL |
| `valor_remuneracao_maio_cc` | Vl Rem Maio CC | decimal | Remuneração nominal de maio em reais (coluna CC, conforme layout de 2015 a 2019). | BRL |
| `valor_remuneracao_maio_sc` | Vl Rem Maio SC | decimal | Remuneração nominal de maio em reais (coluna SC, conforme layout de 2020 em diante). | BRL |
| `valor_remuneracao_junho_cc` | Vl Rem Junho CC | decimal | Remuneração nominal de junho em reais (coluna CC, conforme layout de 2015 a 2019). | BRL |
| `valor_remuneracao_junho_sc` | Vl Rem Junho SC | decimal | Remuneração nominal de junho em reais (coluna SC, conforme layout de 2020 em diante). | BRL |
| `valor_remuneracao_julho_cc` | Vl Rem Julho CC | decimal | Remuneração nominal de julho em reais (coluna CC, conforme layout de 2015 a 2019). | BRL |
| `valor_remuneracao_julho_sc` | Vl Rem Julho SC | decimal | Remuneração nominal de julho em reais (coluna SC, conforme layout de 2020 em diante). | BRL |
| `valor_remuneracao_agosto_cc` | Vl Rem Agosto CC | decimal | Remuneração nominal de agosto em reais (coluna CC, conforme layout de 2015 a 2019). | BRL |
| `valor_remuneracao_agosto_sc` | Vl Rem Agosto SC | decimal | Remuneração nominal de agosto em reais (coluna SC, conforme layout de 2020 em diante). | BRL |
| `valor_remuneracao_setembro_cc` | Vl Rem Setembro CC | decimal | Remuneração nominal de setembro em reais (coluna CC, conforme layout de 2015 a 2019). | BRL |
| `valor_remuneracao_setembro_sc` | Vl Rem Setembro SC | decimal | Remuneração nominal de setembro em reais (coluna SC, conforme layout de 2020 em diante). | BRL |
| `valor_remuneracao_outubro_cc` | Vl Rem Outubro CC | decimal | Remuneração nominal de outubro em reais (coluna CC, conforme layout de 2015 a 2019). | BRL |
| `valor_remuneracao_outubro_sc` | Vl Rem Outubro SC | decimal | Remuneração nominal de outubro em reais (coluna SC, conforme layout de 2020 em diante). | BRL |
| `valor_remuneracao_novembro_cc` | Vl Rem Novembro CC | decimal | Remuneração nominal de novembro em reais (coluna CC, conforme layout de 2015 a 2019). | BRL |
| `valor_remuneracao_novembro_sc` | Vl Rem Novembro SC | decimal | Remuneração nominal de novembro em reais (coluna SC, conforme layout de 2020 em diante). | BRL |

## No lake

- Dataset `pdet/rais-vinculos`, particionado por `ano` e `regiao`: `ano=2017/regiao=ac/rais-vinculos_2017-ac.parquet`. Um Parquet por arquivo da fonte.
- A partição vem do **nome do arquivo**, não das linhas: `rais-vinculos_2025-sul@…7z` vira `ano=2025/regiao=sul`. `regiao` guarda a UF (1985 a 2017) ou a macrorregião (2018 em diante). Arquivo sem região vai para `regiao=__HIVE_DEFAULT_PARTITION__` (os 13 arquivos de UF ignorada, 1985 a 1997).
- `ano` é inteiro; `regiao` é texto.
- O conversor extrai o TXT do `.7z` com o programa `7z`, lê com o DuckDB (latin-1, separador `;`) e grava todas as colunas como texto. Se o cabeçalho não tem `tempo_emprego`, o arquivo é recusado. Se `;` não acha o cabeçalho, tenta com `,` (formato novo).
- Renomeação: cabeçalhos com sufixo ` - Código` (formato de 2023 em diante) perdem o sufixo, mas só para nomes que existem nos layouts antigos; os demais ficam com o sufixo ou com o nome novo (ver abaixo).
- O cabeçalho tem dois títulos iguais (`Tipo Estab`); o segundo vira `tipo_estab_1`.
- Chave: não há; o vínculo não tem identificador. Nulos: nos arquivos de 2022 e antes que foram abertos, nenhum (os campos vêm preenchidos com `0`, `-1` ou espaços); de 2023 em diante há campos vazios (ver Cuidados de uso).
- Linhas: contagem do lake igual à do TXT menos o cabeçalho nos 16 anos conferidos e nos cinco arquivos conferidos de 2023 a 2025 (ver Conteúdo).

Colunas das republicações de 2023 em diante (62 colunas em cada arquivo de 2023, 2024 e 2025, contra 60 nos de 2022), com a coluna equivalente nos layouts anteriores. Os 20 nomes abaixo existem só de 2023 em diante e fazem parte do esquema de referência, com a mesma descrição da coluna equivalente:

| Nome em 2023 em diante | Equivalente anterior |
|---|---|
| `ind_vinculo_ativo_31_12` | `vinculo_ativo_31_12` |
| `faixa_rem_media_sm` | `faixa_remun_media_sm` |
| `faixa_rem_dez_sm` | `faixa_remun_dezem_sm` |
| `ind_estabelecimento_participante_simples` | `ind_simples` |
| `municipio_trab` | `mun_trab` |
| `regiao_adm_df` | `regioes_adm_df` |
| `vl_rem_dezembro_nom` | `vl_remun_dezembro_nom` |
| `vl_rem_dezembro_sm` | `vl_remun_dezembro_sm` |
| `vl_rem_media_nom` | `vl_remun_media_nom` |
| `vl_rem_media_sm` | `vl_remun_media_sm` |
| `sexo` | `sexo_trabalhador` |
| `tipo_admissao_trabalhador` | `tipo_admissao` |
| `tipo_estabelecimento` | `tipo_estab` |
| `tipo_estabelecimento_nome` | `tipo_estab_1` |
| `tipo_deficiencia` | `tipo_defic` |
| `ind_trabalho_intermitente` | `ind_trab_intermitente` |
| `ind_trabalho_parcial` | `ind_trab_parcial` |
| `cbo_2002_ocupacao` | `cbo_ocupacao_2002` |
| `ind_vinculo_abandonado` | `— (nova)` |
| `categoria_trabalhador` | `— (nova)` |

As demais colunas de 2023 em diante têm os mesmos nomes dos layouts de 2022.

## Cuidados de uso

- **Macrorregião `ni` fora do lake.** O lake tem 2023, 2024 e 2025 em seis macrorregiões, mas a `ni` (não identificada) de 2022 a 2025 ainda não foi convertida; somas por ano nesses quatro anos ficam sem esses vínculos (os arquivos `ni` são pequenos, de 2.400 a 16.544 linhas nos três conferidos). Confira a partição `ano`/`regiao` antes de assumir cobertura.
- **Nomes diferentes de 2023 em diante.** Vinte colunas mudaram de nome nas republicações (tabela acima): uma série que atravessa 2022 e 2023 precisa juntar `vinculo_ativo_31_12` com `ind_vinculo_ativo_31_12`, `sexo_trabalhador` com `sexo`, e assim por diante.
- **Formato dos valores muda em 2023.** Nos arquivos de 2023 em diante os decimais usam ponto (`17.4`, `1835.00`), sem espaços à esquerda (`tempo_emprego` incluído); no arquivo `2022-ni` usam vírgula, com espaços (`     0,7`). Nos cinco arquivos conferidos de 2023 a 2025, parte das colunas `vl_*` vem vazia e vira nula no lake (3,5 milhões de nulos em `2023-centrooeste`), enquanto em `2022-ni` as colunas `vl_*` não têm nulos. Trate vírgula e ponto antes de juntar anos.
- **Tudo é texto, sem normalização de formato.** O conversor não converte tipos nem tira zeros à esquerda ou espaços: o mesmo código aparece como `1`, `01` ou `000001`, e valores decimais usam vírgula (`0000686,80`). Converta e normalize antes de comparar anos.
- **O mesmo valor tem formatos diferentes entre anos.** Em 2018-norte, `sexo_trabalhador` e `escolaridade_apos_2005` vêm com 18 espaços à esquerda (`                  01`), em 2017 e 2022 não; `idade` e `qtd_hora_contr` têm espaços à esquerda em alguns anos. Aplique `trim` e converta para inteiro antes de juntar anos.
- **Mesmo conceito, nomes diferentes.** Nomes de coluna mudam com o layout (`cbo_ocupacao`, `cbo_94_ocupacao`, `cbo_ocupacao_2002`; `vl_rem_*_cc` e `vl_rem_*_sc`; `vl_salario_contratual` só em 2018). Faça a união por conceito, não por nome.
- **Duas colunas de tipo de estabelecimento.** `tipo_estab` (código) e `tipo_estab_1` (nome) vêm do mesmo título duplicado no arquivo.
- **Vínculos de UF ignorada.** 1985 a 1997 têm um arquivo à parte (`regiao=__HIVE_DEFAULT_PARTITION__`); somas por UF não os incluem.
- **Raça/cor `99`.** Em 2018-norte, 1.119.280 de 3.682.332 linhas têm `raca_cor` `99`, código que o layout lido não lista (conferido em 2026-11-10).
- **Contagem em 31/12.** Para estoque de empregos use `vinculo_ativo_31_12 = 1`; sem o filtro, o arquivo inclui vínculos encerrados antes do fim do ano.
- **Valores com ponto de milhar.** `vl_salario_contratual` em 2018-norte usa ponto de milhar e vírgula decimal, ao contrário das demais colunas.
- **Cautela com variáveis recentes ou muito desagregadas.** A Nota Técnica MTPS 088/12 avisa que Indicador de Pessoa com Deficiência, Tipo de Deficiência, Subclasse de atividade econômica, Ocupação e Raça/Cor devem ser usadas com cautela: algumas são recentes e, no nível de desagregação fino, podem ter inconsistências; em nível agregado o uso não fica comprometido.
- **Dado pessoal.** Veja o inventário no cabeçalho.

## Exemplos

Número de vínculos ativos em 31/12 por macrorregião em um ano de layout recente (colunas em texto, com `trim`):

```python
import duckdb

duckdb.sql("""
    SELECT regiao, count(*) AS vinculos_ativos
    FROM read_parquet('lake/pdet/rais-vinculos/ano=2018/**/*.parquet', hive_partitioning = true)
    WHERE trim(vinculo_ativo_31_12) = '1'
    GROUP BY regiao ORDER BY regiao
""").show()
```

## Referências

- Microdados RAIS e CAGED do PDET (FTP): ftp://ftp.mtps.gov.br/pdet/microdados/
- Comunicado MTPS 192/12: ftp://ftp.mtps.gov.br/pdet/microdados/COMUNICADO_microdados.pdf
- Nota Técnica MTPS 088/12: ftp://ftp.mtps.gov.br/pdet/microdados/NOTA_TECNICA_microdados.pdf
- Layouts da RAIS (`RAIS_vinculos_layout*.xls`), na pasta de documentação do mesmo FTP.
