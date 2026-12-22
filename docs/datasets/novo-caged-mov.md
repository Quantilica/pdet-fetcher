---
dataset:
  id: "novo-caged-mov"
  fonte: "pdet"
  titulo: "Novo CAGED - movimentações dentro do prazo (microdados)"
  resumo: "Movimentações do Novo CAGED declaradas dentro do prazo, de 2020-01 em diante, não identificadas."
  orgao: "Ministério do Trabalho e Emprego (MTE), Programa de Disseminação das Estatísticas do Trabalho (PDET)"
  pagina_oficial: "ftp://ftp.mtps.gov.br/pdet/microdados/NOVO%20CAGED/"
  licenca: "Não informada pela fonte. O Comunicado MTPS 192/12 e a Nota Técnica MTPS 088/12 (ftp://ftp.mtps.gov.br/pdet/microdados/) descrevem os microdados como não identificados e não declaram licença nem termo de uso"
  periodicidade: "mensal (por mês de divulgação)"
  cobertura: {inicio: "2020-01", fim: "em-curso"}
  unidade: "movimentação (admissão ou desligamento) declarada dentro do prazo"
  granularidade: {espacial: "município do estabelecimento", temporal: "mês"}
  formato_bruto: "7z com um TXT por mês (CAGEDMOV, CAGEDFOR ou CAGEDEXC + AAAAMM), UTF-8, separador ponto e vírgula, decimal com vírgula (ponto decimal nos arquivos de 2023-08 e 2023-09)"
  lake: {estado: convertido, particoes: [ano, mes], chave: [], colunas: 28}
  unidades_de_medida:
    valor_salario: "R$"
    valor_salario_fixo: "R$"
    saldo_movimentacao: "movimentações (+1 admissão, -1 desligamento)"
    quantidade_horas_contratuais: "horas por semana"
  dados_pessoais:
  - coluna: "sexo"
    categoria: "sexo"
  - coluna: "codigo_raca_cor"
    categoria: "raça/cor"
  - coluna: "idade"
    categoria: "idade"
  - coluna: "codigo_tipo_deficiencia"
    categoria: "saúde (deficiência)"
  - coluna: "codigo_grau_instrucao"
    categoria: "escolaridade"
  - coluna: "codigo_cbo_2002"
    categoria: "ocupação"
  - coluna: "codigo_categoria_trabalhador"
    categoria: "categoria do trabalhador (inclui aprendiz, doméstico, intermitente)"
  - coluna: "valor_salario"
    categoria: "renda individual; idem valor_salario_fixo"
  - coluna: "codigo_municipio_ibge_6"
    categoria: "localização (município do estabelecimento); idem codigo_uf e codigo_regiao"
  eras:
  - {desde: "2021-10", mudanca: "a metodologia de consolidação dos dados do eSocial, CAGED e Empregador Web é atualizada para captar mais movimentações (competência de outubro de 2021)"}
  revisado_em: "2026-11-10"
  versao_fetcher: "0.8.3"
---

# Novo CAGED - movimentações dentro do prazo (microdados)

## Resumo

O Novo CAGED substitui o CAGED estatístico a partir de 2020. Este arquivo traz as movimentações (admissões e desligamentos) declaradas dentro do prazo, uma por linha.

São microdados individuais, mas a fonte os classifica como não identificados: não há nome, CPF nem PIS. As colunas abaixo descrevem pessoas e, combinadas, podem permitir reidentificação; trate como dado pessoal. Este repositório não reproduz valores individuais.

## Ficha técnica

<!-- gerado:ficha -->

| Campo | Valor |
|---|---|
| Dataset | `pdet/novo-caged-mov` |
| Órgão | Ministério do Trabalho e Emprego (MTE), Programa de Disseminação das Estatísticas do Trabalho (PDET) |
| Página oficial | ftp://ftp.mtps.gov.br/pdet/microdados/NOVO%20CAGED/ |
| Licença | Não informada pela fonte. O Comunicado MTPS 192/12 e a Nota Técnica MTPS 088/12 (ftp://ftp.mtps.gov.br/pdet/microdados/) descrevem os microdados como não identificados e não declaram licença nem termo de uso |
| Periodicidade | mensal (por mês de divulgação) |
| Cobertura | 2020-01 a em-curso |
| Unidade (uma linha) | movimentação (admissão ou desligamento) declarada dentro do prazo |
| Granularidade | espacial: município do estabelecimento; temporal: mês |
| Formato bruto | 7z com um TXT por mês (CAGEDMOV, CAGEDFOR ou CAGEDEXC + AAAAMM), UTF-8, separador ponto e vírgula, decimal com vírgula (ponto decimal nos arquivos de 2023-08 e 2023-09) |
| Estado no lake | convertido |
| Partições | `ano`, `mes` |
| Chave | — |
| Colunas | 28 |
| Unidades de medida | `valor_salario`: R$; `valor_salario_fixo`: R$; `saldo_movimentacao`: movimentações (+1 admissão, -1 desligamento); `quantidade_horas_contratuais`: horas por semana |
| Dados pessoais | `sexo` (sexo); `codigo_raca_cor` (raça/cor); `idade` (idade); `codigo_tipo_deficiencia` (saúde (deficiência)); `codigo_grau_instrucao` (escolaridade); `codigo_cbo_2002` (ocupação); `codigo_categoria_trabalhador` (categoria do trabalhador (inclui aprendiz, doméstico, intermitente)); `valor_salario` (renda individual; idem valor_salario_fixo); `codigo_municipio_ibge_6` (localização (município do estabelecimento); idem codigo_uf e codigo_regiao) |
| Eras | 2021-10: a metodologia de consolidação dos dados do eSocial, CAGED e Empregador Web é atualizada para captar mais movimentações (competência de outubro de 2021) |
| Revisado em | 2026-11-10 |
| Versão do fetcher | 0.8.3 |

## Origem e coleta

- O fetcher baixa do FTP do PDET (`ftp://ftp.mtps.gov.br/pdet/microdados/NOVO%20CAGED/`) e guarda em `novo-caged-mov/<ano>/novo-caged-mov_AAAAMM@AAAAMMDD.7z`; o lake converte a versão mais recente de cada mês.
- Conferido no bruto em 2026-11-10: 81 arquivos, uma versão cada, sem lacuna entre 2020-01 e 2026-09.
- Desde janeiro de 2020 o Caged foi substituído pelo eSocial para parte das empresas (Portaria SEPRT 1.127/2019); o Novo CAGED consolida eSocial, Caged e Empregador Web, com imputação de dados de outras fontes em partes do período (documento "Sobre o Novo CAGED"). Os microdados mensais publicados até a competência de setembro de 2021 foram movidos para uma pasta "Legado" no FTP; os arquivos baixados aqui são os da nova consolidação.
- Há três arquivos por competência: movimentações (`CAGEDMOV`), fora do prazo (`CAGEDFOR`) e excluídas (`CAGEDEXC`), cada um um dataset.

## Conteúdo

- Uma linha por movimentação dentro do prazo. Em 2020-01 há 2.677.294 linhas; em 2026-09, 4.307.569.
- Cobertura nominal: 2020-01 a 2026-09 (listagem do bruto), em curso.
- Amostra convertida: 2020, 2026; as contagens valem para os dois meses 2020-01 e 2026-09.
- Conferência de linhas: iguais às do TXT menos o cabeçalho nos arquivos convertidos.
- Competências do Novo CAGED não se somam ao CAGED estatístico: a série é nova.

## Variáveis

Nomes do cabeçalho do TXT, normalizados (sem acento e sem `_`); rótulos de código do layout oficial `Layout Não-identificado Novo Caged Movimentação.xlsx`. Todas as colunas são texto e todas existem em todos os meses amostrados.

| Coluna no lake | Na fonte | Tipo | Descrição | Unidade / códigos | Período |
|---|---|---|---|---|---|
| `competencia_movimentacao` | `competênciamov` | data | Primeiro dia do mês da competência da movimentação (origem AAAAMM). | — | — |
| `codigo_regiao` | `região` | texto | Código IBGE da grande região (1 a 5; 9 ou 99 não identificado). | — | — |
| `codigo_uf` | `uf` | texto | Código IBGE da unidade da federação (2 dígitos; 99 não identificado). | — | — |
| `codigo_municipio_ibge_6` | `município` | texto | Código do município segundo o IBGE sem o dígito verificador (6 dígitos; 999999 não identificado). | — | — |
| `codigo_cnae_2_secao` | `seção` | texto | Letra da seção da CNAE 2.0 (A a U; Z não identificado). | — | — |
| `codigo_cnae_2_subclasse` | `subclasse` | texto | Código da subclasse da CNAE 2.0 (7 dígitos; 9999999 não identificado). | — | — |
| `saldo_movimentacao` | `saldomovimentação` | inteiro | Saldo da movimentação (+1 admissão, -1 desligamento). | movimentações | — |
| `codigo_cbo_2002` | `cbo2002ocupação` | texto | Código da ocupação segundo a CBO 2002 (6 dígitos; 999999 não identificado). | — | — |
| `codigo_categoria_trabalhador` | `categoria` | texto | Código da categoria do trabalhador (eSocial). | — | — |
| `codigo_grau_instrucao` | `graudeinstrução` | texto | Código do grau de instrução do trabalhador. | — | — |
| `idade` | `idade` | inteiro | Idade do trabalhador em anos. | anos | — |
| `quantidade_horas_contratuais` | `horascontratuais` | número | Horas contratuais semanais. | horas/semana | — |
| `codigo_raca_cor` | `raçacor` | texto | Código de raça ou cor do trabalhador. | — | — |
| `sexo` | `sexo` | texto | Código do sexo do trabalhador (1 homem, 3 mulher, 9 não identificado). | — | — |
| `codigo_tipo_empregador` | `tipoempregador` | texto | Código do tipo de empregador (0 CNPJ raiz, 2 CPF, 9 não identificado). | — | — |
| `codigo_tipo_estabelecimento` | `tipoestabelecimento` | texto | Código do tipo de estabelecimento (1 CNPJ, 3 CAEPF, 4 CNO, 5 CEI, 9 não identificado). | — | — |
| `codigo_tipo_movimentacao` | `tipomovimentação` | texto | Código do tipo de movimentação. | — | — |
| `codigo_tipo_deficiencia` | `tipodedeficiência` | texto | Código do tipo de deficiência do trabalhador. | — | — |
| `indicador_trabalho_intermitente` | `indtrabintermitente` | texto | Código indicador de trabalhador intermitente (0 não, 1 sim, 9 não identificado). | — | — |
| `indicador_trabalho_parcial` | `indtrabparcial` | texto | Código indicador de trabalhador parcial (0 não, 1 sim, 9 não identificado). | — | — |
| `valor_salario` | `salário` | decimal | Salário mensal declarado em reais (até 10 casas decimais na fonte). | R$ | — |
| `codigo_tamanho_estabelecimento_janeiro` | `tamestabjan` | texto | Código da faixa de emprego do estabelecimento em janeiro. | — | — |
| `indicador_aprendiz` | `indicadoraprendiz` | lógico | Indicador de trabalhador aprendiz (1 verdadeiro, 0 falso). | — | — |
| `codigo_origem_informacao` | `origemdainformação` | texto | Código da origem da declaração (1 eSocial, 2 CAGED, 3 Empregador Web). | — | — |
| `competencia_declarada` | `competênciadec` | data | Primeiro dia do mês da competência da declaração (origem AAAAMM). | — | — |
| `indicador_fora_prazo` | `indicadordeforadoprazo` | lógico | Indicador de declaração fora do prazo (1 verdadeiro, 0 falso). | — | — |
| `codigo_unidade_salario` | `unidadesaláriocódigo` | texto | Código da unidade de pagamento da parte fixa da remuneração. | — | — |
| `valor_salario_fixo` | `valorsaláriofixo` | decimal | Salário base referente à parte fixa da remuneração em reais (até 10 casas decimais na fonte). | R$ | — |

## No lake

- Dataset `pdet/novo-caged-mov`, particionado por `ano` e `mes` (do nome do arquivo `novo-caged-mov_AAAAMM@…7z`): `ano=2026/mes=09/novo-caged-mov_202609.parquet`.
- O conversor lê o TXT em UTF-8 (os arquivos do Novo CAGED são UTF-8, ao contrário dos demais), separador `;`, e aplica o contrato empacotado (`contratos/novo-caged-mov.columns.toml`, `schema_version = 2`): competências em `date32[day]`, `saldo_movimentacao` e `idade` em `int32`, `quantidade_horas_contratuais` em `float64`, `valor_salario` e `valor_salario_fixo` em `decimal128(24, 10)` (separador decimal `ambos`), flags binárias em `bool` e códigos em `string`. Exige `codigo_municipio_ibge_6` e `sexo`.
- Chave: não há. Nulos na amostra: `idade` 5.326 vazios, `horascontratuais` 7.830, `valorsalariofixo` 460.015 (nos meses de mov amostrados); o resto sem vazios.
- Linhas: iguais às do TXT menos o cabeçalho.

## Cuidados de uso

- **Tipos no lake.** O conversor aplica `schema_version = 2` (datas, decimais com separador `ambos`, inteiros e booleanos tipados); indicadores com código `9` permanecem `string`.
- **Mês de divulgação, não de ocorrência.** Os arquivos seguem o mês da divulgação; `competencia_movimentacao` é o mês da movimentação e `competencia_declarada`, o da declaração. Separe os dois.
- **Os três arquivos se combinam.** O saldo oficial de um mês soma as movimentações dentro do prazo (`mov`), as fora do prazo (`for`) e subtrai as excluídas (`exc`): a exclusão de uma admissão reduz o saldo e a de um desligamento o eleva (Leia-me do FTP). Não use só um deles.
- **Faixas “ignorado”.** Em `novo-caged-mov` (amostra de 2020-01 e 2026-09), `codigo_tamanho_estabelecimento_janeiro` é `99` (ignorado) em 63% das linhas e `codigo_regiao` `99` em 938 linhas.
- **Sexo codificado diferente do CAGED antigo.** Aqui `1` homem e `3` mulher (e `9`); no CAGED estatístico `1` e `2`.
- **Salário.** `valor_salario` e `valor_salario_fixo` são `decimal128(24, 10)`; o valor zero e a unidade de pagamento (`codigo_unidade_salario`) importam antes de comparar salários.
- **Imputação e mudanças metodológicas.** Os dados de 2020 a 2021 incluem imputação de desligamentos não declarados ao eSocial; a metodologia mudou em outubro de 2021 (documento "Sobre o Novo CAGED").
- **Cautela com variáveis recentes ou muito desagregadas.** A Nota Técnica MTPS 088/12 avisa que Indicador de Pessoa com Deficiência, Tipo de Deficiência, Subclasse de atividade econômica, Ocupação e Raça/Cor devem ser usadas com cautela: algumas são recentes e, no nível de desagregação fino, podem ter inconsistências; em nível agregado o uso não fica comprometido.
- **Dado pessoal.** Veja o inventário no cabeçalho.

## Exemplos

Saldo de empregos por UF em setembro de 2026 (movimentações dentro do prazo; some `for` e subtraia `exc` para o saldo oficial):

```python
import duckdb

duckdb.sql("""
    SELECT codigo_uf, sum(saldo_movimentacao) AS saldo
    FROM read_parquet('lake/pdet/novo-caged-mov/ano=2026/mes=09/*.parquet')
    GROUP BY codigo_uf ORDER BY saldo DESC
""").show()
```

## Referências

- Microdados do PDET (FTP): ftp://ftp.mtps.gov.br/pdet/microdados/NOVO%20CAGED/
- Sobre o Novo CAGED e Leia-me, na pasta de documentação do FTP.
- Layout dos microdados não identificados do Novo CAGED (`Layout Não-identificado Novo Caged Movimentação.xlsx`).
