# Microdados do PDET (`pdet`)

O `pdet-fetcher` coleta os microdados da RAIS e do CAGED publicados pelo Programa de Disseminação das Estatísticas do Trabalho (PDET) do Ministério do Trabalho e Emprego e os converte para o lake em Parquet. Os microdados vêm do FTP do PDET (`ftp://ftp.mtps.gov.br/pdet/microdados/`) e são descritos pelo próprio PDET como **não identificados**: não há nome, CPF nem PIS, mas o perfil individual (sexo, idade, raça/cor, deficiência, remuneração) está presente e deve ser tratado como dado pessoal.

| Dataset | O que é | Origem (pasta do FTP) | Período | Página |
|---|---|---|---|---|
| `rais-vinculos` | Vínculos empregatícios do ano-base | `RAIS/` | 1985 a 2025 (no lake, falta a macrorregião `ni` de 2022 a 2025) | [rais-vinculos](datasets/rais-vinculos.md) |
| `rais-estabelecimentos` | Estabelecimentos do ano-base e o estoque de vínculos | `RAIS/` | 1985 a 2025 | [rais-estabelecimentos](datasets/rais-estabelecimentos.md) |
| `caged` | CAGED estatístico: admissões e desligamentos | `CAGED/` | 2007-01 a 2019-12 | [caged](datasets/caged.md) |
| `caged-ajustes` | Declarações do CAGED fora do prazo | `CAGED_AJUSTES/` | 2002 a 2019-12 | [caged-ajustes](datasets/caged-ajustes.md) |
| `caged-2020-mov` | Novo CAGED, movimentações dentro do prazo | `NOVO CAGED/` | 2020-01 em diante | [caged-2020-mov](datasets/caged-2020-mov.md) |
| `caged-2020-for` | Novo CAGED, movimentações fora do prazo | `NOVO CAGED/` | 2020-02 em diante | [caged-2020-for](datasets/caged-2020-for.md) |
| `caged-2020-exc` | Novo CAGED, movimentações excluídas | `NOVO CAGED/` | 2020-04 em diante | [caged-2020-exc](datasets/caged-2020-exc.md) |

## Como o PDET publica

- Os arquivos ficam em um FTP, em `.7z` ou `.zip` com um TXT dentro. A RAIS sai por ano (e, por UF até 2017 e por macrorregião de 2018 em diante); o CAGED, por mês. O PDET guarda ao lado a documentação (layouts em XLS, notas técnicas, comunicados).
- A fonte republica arquivos de anos antigos (por exemplo, `rais-vinculos_1986-sp` teve republicações em 2026). O fetcher guarda cada versão com a data de coleta no nome (`<arquivo>@AAAAMMDD`) e o lake converte a mais recente.
- Desde 2020, o Novo CAGED (eSocial) substitui o CAGED estatístico; as duas séries têm metodologias diferentes.
- A pasta do FTP tem os avisos do PDET (Comunicado MTPS 192/12 e Nota Técnica MTPS 088/12): os microdados são “não identificados”, e variáveis como deficiência, subclasse de atividade, ocupação e raça/cor devem ser usadas com cautela. Nenhum dos dois documentos declara uma licença ou termo de uso; a licença está registrada como “não informada pela fonte” em todos os datasets.

## Como os conjuntos se relacionam

- **CAGED × RAIS.** O CAGED conta movimentações (fluxo); a RAIS conta vínculos do ano (estoque em 31/12 em `vinculo_ativo_31_12`). Os totais não coincidem.
- **CAGED × ajustes.** O saldo do mês em `caged` não inclui as declarações fora do prazo, que estão em `caged-ajustes`.
- **CAGED estatístico × Novo CAGED.** O Novo CAGED (2020 em diante) é outra série; use os três arquivos (`mov`, `for`, `exc`) juntos para o saldo.
- **RAIS vínculos × estabelecimentos.** `rais-estabelecimentos` traz o estoque de vínculos ativos em 31/12 por estabelecimento; `rais-vinculos` traz cada vínculo.

## Quebras que valem para mais de um conjunto

| Desde | Mudança | Afeta |
|---|---|---|
| 2018 | Os arquivos da RAIS passam de UF para macrorregião | `rais-vinculos` |
| 2020-01 | O CAGED estatístico é substituído pelo Novo CAGED | `caged`, `caged-2020-*` |
| 2023 | As republicações da RAIS passam a CSV com vírgula e extensão `.COMT` e nomes de coluna novos; o conversor as lê com `quantilica-analytics` 0.11.2 ou superior. No lake: `rais-estabelecimentos` 2023 a 2025 e `rais-vinculos` 2023 a 2025 em seis macrorregiões (62 colunas por arquivo; falta a `ni`) | `rais-vinculos`, `rais-estabelecimentos` |

## Outras publicações do PDET

Além dos microdados, o PDET publica painéis e notas técnicas que não são coletados aqui:

- **Ajustes do CAGED.** Desde janeiro de 2011 o MTE divulga duas séries de emprego: uma sem as declarações fora do prazo (a série tradicional) e outra com os ajustes (Nota Técnica 082/2011). As tabelas prontas por recorte geográfico e setorial ficam em `https://bi.mte.gov.br/bgcaged/caged_fora_do_prazo/index.htm`; os microdados correspondentes são o conjunto `caged-ajustes`.
- **CAGED-EEC (Evolução do Emprego do CAGED).** Painel com tabelas de evolução do emprego por setor, estados, regiões metropolitanas e municípios, no mês, no ano e em doze meses (dados fora do prazo a partir de 12/2010). Fica em `http://bi.mte.gov.br/eec/pages/consultas/evolucaoEmprego/consultaEvolucaoEmprego.xhtml#relatorioSetor` e não tem microdados coletados aqui.

## SQL

Os arquivos em `docs/sql/` são o DDL (`CREATE TABLE`) das tabelas do PDET, para quem carrega os Parquets do lake num banco relacional. A coleta e a conversão não os usam.

Os códigos categóricos (sexo, raça/cor, escolaridade) não são os mesmos entre RAIS, CAGED estatístico e Novo CAGED; consulte o dicionário de cada página.
