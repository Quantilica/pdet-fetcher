---
dataset:
  id: "caged-ajustes"
  fonte: "pdet"
  titulo: "CAGED - ajustes de declarações fora do prazo (2002 a 2019)"
  resumo: "Movimentações do CAGED declaradas fora do prazo, de 2002 a 2019, usadas para ajustar o saldo de emprego."
  orgao: "Ministério do Trabalho e Emprego (MTE), Programa de Disseminação das Estatísticas do Trabalho (PDET)"
  pagina_oficial: "ftp://ftp.mtps.gov.br/pdet/microdados/CAGED_AJUSTES/"
  licenca: "Não informada pela fonte. O Comunicado MTPS 192/12 e a Nota Técnica MTPS 088/12 (ftp://ftp.mtps.gov.br/pdet/microdados/) descrevem os microdados como não identificados e não declaram licença nem termo de uso"
  periodicidade: "mensal desde 2010-01; anual de 2002 a 2009; encerrado em 2019-12"
  cobertura: {inicio: "2002", fim: "2019-12"}
  unidade: "movimentação (admissão ou desligamento) declarada fora do prazo"
  granularidade: {espacial: "município do estabelecimento", temporal: "mês da movimentação"}
  formato_bruto: "7z com um TXT por mês (2010 a 2019) ou por ano (2002 a 2009), latin-1, separador ponto e vírgula"
  lake: {estado: convertido, particoes: [ano, mes], chave: [], colunas: 44}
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
  - {desde: "2010-01", mudanca: "os arquivos passam de anuais a mensais"}
  - {desde: "2011-01", mudanca: "o MTE passa a divulgar duas séries do CAGED, com e sem os ajustes (Nota Técnica 082/2011)"}
  revisado_em: "2026-11-10"
  versao_fetcher: "0.8.3"
---

# CAGED - ajustes de declarações fora do prazo (2002 a 2019)

## Resumo

As declarações do CAGED entregues depois do prazo não entram no CAGED estatístico do mês. O MTE as divulga à parte, nos "ajustes", e a partir de janeiro de 2011 passou a publicar duas séries de emprego: uma sem os ajustes (a série tradicional) e outra com eles (fonte: README do pacote, citando a Nota Técnica 082/2011).

São microdados individuais, mas a fonte os classifica como não identificados: não há nome, CPF nem PIS. As colunas abaixo descrevem pessoas e, combinadas, podem permitir reidentificação; trate como dado pessoal. Este repositório não reproduz valores individuais.

## Ficha técnica

<!-- gerado:ficha -->

| Campo | Valor |
|---|---|
| Dataset | `pdet/caged-ajustes` |
| Órgão | Ministério do Trabalho e Emprego (MTE), Programa de Disseminação das Estatísticas do Trabalho (PDET) |
| Página oficial | ftp://ftp.mtps.gov.br/pdet/microdados/CAGED_AJUSTES/ |
| Licença | Não informada pela fonte. O Comunicado MTPS 192/12 e a Nota Técnica MTPS 088/12 (ftp://ftp.mtps.gov.br/pdet/microdados/) descrevem os microdados como não identificados e não declaram licença nem termo de uso |
| Periodicidade | mensal desde 2010-01; anual de 2002 a 2009; encerrado em 2019-12 |
| Cobertura | 2002 a 2019-12 |
| Unidade (uma linha) | movimentação (admissão ou desligamento) declarada fora do prazo |
| Granularidade | espacial: município do estabelecimento; temporal: mês da movimentação |
| Formato bruto | 7z com um TXT por mês (2010 a 2019) ou por ano (2002 a 2009), latin-1, separador ponto e vírgula |
| Estado no lake | convertido |
| Partições | `ano`, `mes` |
| Chave | — |
| Colunas | 44 |
| Unidades de medida | `valor_salario_mensal`: R$; `saldo_movimentacao`: movimentações (+1 admissão, -1 desligamento); `tempo_emprego`: meses; `quantidade_horas_contratuais`: horas por semana |
| Dados pessoais | `sexo` (sexo); `codigo_raca_cor` (raça/cor); `idade` (idade); `indicador_pessoa_deficiencia` (saúde (deficiência); idem codigo_tipo_deficiencia); `codigo_grau_instrucao` (escolaridade); `codigo_cbo_2002` (ocupação); `valor_salario_mensal` (renda individual); `codigo_municipio_ibge_6` (localização (município do estabelecimento); idem codigo_uf e as colunas de bairro, distrito e região); `tempo_emprego` (dados do vínculo (tempo de emprego, competência de admissão ou desligamento)) |
| Eras | 2010-01: os arquivos passam de anuais a mensais; 2011-01: o MTE passa a divulgar duas séries do CAGED, com e sem os ajustes (Nota Técnica 082/2011) |
| Revisado em | 2026-11-10 |
| Versão do fetcher | 0.8.3 |

## Origem e coleta

- O fetcher baixa do FTP do PDET (`ftp://ftp.mtps.gov.br/pdet/microdados/CAGED_AJUSTES/`) e guarda em `caged-ajustes/<ano>/caged-ajustes_<ano ou AAAAMM>@AAAAMMDD.7z`.
- Conferido no bruto em 2026-11-10: 128 arquivos, 8 anuais (2002 a 2009) e 120 mensais (2010-01 a 2019-12, sem lacuna), uma versão cada.
- O layout oficial (`2CAGEDEST_AjustesForaPrazo_layout_Atualizado.xls`) está no FTP, mas o arquivo não pôde ser lido nesta revisão (erro de codificação). As descrições abaixo vêm do layout do CAGED estatístico, que tem as mesmas variáveis; as colunas exclusivas dos ajustes estão marcadas como inferidas.

## Conteúdo

- Uma linha por movimentação declarada fora do prazo. Amostra convertida: 2002 (arquivo anual, 901.889 linhas) e 2019-12 (80.023 linhas).
- Cobertura nominal: 2002 a 2019-12.
- Conferência de linhas: iguais às do TXT menos o cabeçalho nos dois arquivos.
- Os arquivos anuais (2002 a 2009) caem em `mes=__HIVE_DEFAULT_PARTITION__`, porque o nome não traz o mês.

## Variáveis

Mesmo conjunto de variáveis do `caged`, com `competencia_movimentacao`, `ano_movimentacao` e `regiao_metro_mte` próprias dos ajustes. A coluna Período mostra os anos amostrados (2002 e 2019). Todas as colunas são texto.

| Coluna no lake | Na fonte | Tipo | Descrição | Unidade / códigos | Período |
|---|---|---|---|---|---|
| `admitidos_desligados` | `Admitidos/Desligados` | texto | Código indicador de admissão (01) ou desligamento (02). | — | — |
| `competencia_movimentacao` | `Competência Movimentação` | data | Primeiro dia do mês da competência da movimentação ajustada (origem AAAAMM). | — | — |
| `codigo_municipio_ibge_6` | `Município` | texto | Código do município segundo o IBGE sem o dígito verificador (6 dígitos). | — | — |
| `ano_movimentacao` | `Ano Movimentação` | inteiro | Ano da movimentação ajustada ({ñ c} convertido para nulo). | — | — |
| `codigo_cbo_94` | `CBO 94 Ocupação` | texto | Código da ocupação segundo a CBO 1994. | — | — |
| `codigo_cbo_2002` | `CBO 2002 Ocupação` | texto | Código da ocupação segundo a CBO 2002 (6 dígitos). | — | — |
| `codigo_cnae_1_classe` | `CNAE 1.0 Classe` | texto | Código da classe de atividade econômica na CNAE 1.0 (5 dígitos). | — | — |
| `codigo_faixa_empregos_inicio_janeiro` | `Faixa Empr Início Jan` | texto | Código da faixa de tamanho do estabelecimento em janeiro. | — | — |
| `codigo_grau_instrucao` | `Grau Instrução` | texto | Código do grau de instrução do trabalhador. | — | — |
| `quantidade_horas_contratuais` | `Qtd Hora Contrat` | inteiro | Quantidade de horas contratuais semanais. | horas/semana | — |
| `codigo_subsetor_ibge` | `IBGE Subsetor` | texto | Código do subsetor econômico segundo o IBGE. | — | — |
| `idade` | `Idade` | inteiro | Idade do trabalhador em anos. | anos | — |
| `indicador_aprendiz` | `Ind Aprendiz` | texto | Código indicador de vínculo de aprendiz (0 não, 1 sim, 9 não identificado). | — | — |
| `valor_salario_mensal` | `Salário Mensal` | decimal | Salário mensal declarado em reais. | R$ | — |
| `saldo_movimentacao` | `Saldo Mov` | inteiro | Saldo da movimentação (+1 admissão, -1 desligamento). | movimentações | — |
| `sexo` | `Sexo` | texto | Código do sexo do trabalhador (1 masculino, 2 feminino, -1 ignorado). | — | — |
| `tempo_emprego` | `Tempo Emprego` | número | Tempo de emprego do trabalhador em meses. | meses | — |
| `codigo_tipo_estabelecimento` | `Tipo Estab` | texto | Código do tipo de estabelecimento (1 CNPJ, 3 CEI, 9 não identificado, -1 ignorado). | — | — |
| `codigo_tipo_movimentacao` | `Tipo Mov Desagregado` | texto | Código do tipo de movimentação desagregado. | — | — |
| `codigo_uf` | `UF` | texto | Código IBGE da unidade da federação do estabelecimento (2 dígitos). | — | — |
| `competencia_declarada` | `Competência Declarada` | data | Primeiro dia do mês da competência da declaração fora do prazo (origem AAAAMM). | — | — |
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
| `codigo_regiao_metro_mte` | `Região Metro MTE` | texto | Código da região metropolitana segundo classificação do MTE. | — | — |
| `codigo_cnae_2_subclasse` | `CNAE 2.0 Subclas` | texto | Código da subclasse de atividade econômica na CNAE 2.0 (7 dígitos). | — | — |
| `codigo_raca_cor` | `Raça Cor` | texto | Código de raça ou cor do trabalhador. | — | — |
| `indicador_pessoa_deficiencia` | `Ind Portador Defic` | texto | Código indicador de pessoa com deficiência (0 não, 1 sim, 9 não identificado). | — | — |
| `codigo_tipo_deficiencia` | `Tipo Defic` | texto | Código do tipo de deficiência do trabalhador. | — | — |
| `indicador_trabalho_parcial` | `Ind Trab Parcial` | lógico | Indicador de contrato de trabalho parcial (1 verdadeiro, 0 falso). | — | — |
| `indicador_trabalho_intermitente` | `Ind Trab Intermitente` | lógico | Indicador de contrato de trabalho intermitente (1 verdadeiro, 0 falso). | — | — |

## No lake

- Dataset `pdet/caged-ajustes`, particionado por `ano` e `mes`: `ano=2019/mes=12/…` para os mensais e `ano=2002/mes=__HIVE_DEFAULT_PARTITION__/…` para os anuais.
- A partição vem do nome do arquivo. O conversor aplica o contrato empacotado (`contratos/caged-ajustes.columns.toml`, `schema_version = 2`): `competencia_movimentacao` e `competencia_declarada` em `date32[day]`, `ano_movimentacao` em `int32` (`{ñ c` vira nulo), `valor_salario_mensal` em `decimal128(18, 2)`, `tempo_emprego` em `float64` e códigos como `string`. Exige `codigo_municipio_ibge_6` e `sexo`.
- Chave: não há. Linhas: iguais às do TXT menos o cabeçalho.

## Cuidados de uso

- **Tipos no lake.** O conversor aplica `schema_version = 2` (datas, decimais, inteiros e booleanos tipados); códigos e indicadores com código `9` permanecem `string`.
- **Meses de 2002 a 2009 sem partição.** Os arquivos anuais ficam em `mes=__HIVE_DEFAULT_PARTITION__`; o mês da movimentação está em `competencia_movimentacao`.
- **Ajustes não substituem o CAGED.** Os ajustes são movimentações adicionais, de competência anterior; o saldo "com ajuste" de um mês soma `caged` e os ajustes declarados até ele. A fonte documenta as duas séries; não verifiquei a soma.
- **Semântica de duas competências.** `competencia_declarada` e `competencia_movimentacao` têm sentido inferido pelo nome; confirme no layout oficial.
- **Saldo e códigos em formatos variados**, como no `caged` (`saldo_mov` de 2002 e 2019 em formatos diferentes).
- **Cautela com variáveis recentes ou muito desagregadas.** A Nota Técnica MTPS 088/12 avisa que Indicador de Pessoa com Deficiência, Tipo de Deficiência, Subclasse de atividade econômica, Ocupação e Raça/Cor devem ser usadas com cautela: algumas são recentes e, no nível de desagregação fino, podem ter inconsistências; em nível agregado o uso não fica comprometido.
- **Dado pessoal.** Veja o inventário no cabeçalho.

## Exemplos

Saldo dos ajustes de dezembro de 2019 por UF:

```python
import duckdb

duckdb.sql("""
    SELECT codigo_uf, sum(saldo_movimentacao) AS saldo
    FROM read_parquet('lake/pdet/caged-ajustes/ano=2019/mes=12/*.parquet')
    GROUP BY codigo_uf ORDER BY saldo
""").show()
```

## Referências

- Microdados do PDET (FTP): ftp://ftp.mtps.gov.br/pdet/microdados/
- Nota Técnica 082/2011 (índice de emprego com ajustes), citada pelo PDET.
