# Pix no Brasil

Projeto de engenharia de dados que usa dados abertos do Banco Central do Brasil para analisar as transações Pix por estado e mês. O painel apresenta quantidade de transações, valor enviado e ticket médio geral, de pessoas físicas (PF) e de pessoas jurídicas (PJ).

**[Acesse o painel interativo](https://michellucci.github.io/pix-databricks/)**

## Fluxo dos dados

| Etapa | O que acontece |
| --- | --- |
| Coleta | O GitHub Actions consulta a API de dados abertos do Banco Central e envia os arquivos JSON para um volume no Databricks. |
| Bronze | Um notebook PySpark lê os arquivos brutos e insere registros novos ou atualiza os que mudaram. |
| Silver | Um notebook padroniza os dados, incluindo os nomes usados nas análises. |
| Gold | Um notebook agrega os dados por estado e mês e calcula os indicadores do painel. |
| Publicação | Após a coleta, outro workflow aguarda o job do Databricks, exporta a Gold para CSV, faz commit dos dados alterados e publica o painel no GitHub Pages. |

## Estrutura do repositório

- [`.github/workflows/`](.github/workflows/) — workflows de coleta e publicação.
- [`databricks/src/`](databricks/src/) — notebooks Bronze, Silver e Gold e módulo Python reutilizável.
- [`databricks/dashboards/`](databricks/dashboards/) — definição exportada do dashboard nativo do Databricks.
- [`docs/`](docs/) — painel público e CSV com os indicadores agregados.

## Tecnologias

Databricks Free Edition, PySpark, Delta Lake, Unity Catalog, GitHub Actions e GitHub Pages.

## Atualização automática do painel

Em **Settings → Secrets and variables → Actions**, configure:

| Tipo | Nome | Conteúdo |
| --- | --- | --- |
| Secret | `DATABRICKS_HOST` | URL HTTPS do workspace |
| Secret | `DATABRICKS_TOKEN` | Token com acesso ao job, à Gold e ao SQL Warehouse |
| Variable | `DATABRICKS_WAREHOUSE_ID` | ID do SQL Warehouse usado na exportação |

O job do Databricks deve se chamar `job_pix_raw_to_bronze`, com as três tarefas
Bronze, Silver e Gold presentes no JSON de `databricks/jobs/`. Seu gatilho de
chegada de arquivos deve estar ativo. O token precisa conseguir consultar esse job,
usar o Warehouse e ler `workspace.gold.pix_estado_mes`.

Após o sucesso de **Coletar Pix por município** na `main`, o workflow
**Atualizar CSV e publicar painel** aguarda até 30 minutos por uma execução do job
iniciada desde o começo da coleta, com sucesso nas três tarefas. Ele consulta a
Gold pela Statement Execution API, valida os dados e atualiza
`docs/pix_estado_mes.csv`. Dados vazios, duplicados, métricas inválidas,
resultados incompletos ou perda de chaves já publicadas interrompem a atualização.

O workflow cria um commit apenas quando o CSV muda e publica o Pages na mesma
execução. Isso evita depender de outro workflow disparado pelo commit do
`GITHUB_TOKEN`. A branch `main` precisa permitir o push do GitHub Actions; regras
de proteção que exijam PR podem impedir essa etapa. O Pages deve estar configurado
para publicação por **GitHub Actions**, como no workflow existente.

Para publicar a Gold que já está pronta, execute manualmente **Atualizar CSV e
publicar painel → Run workflow**, na `main`. Nesse modo não há nova coleta nem
espera pelo job: execute quando o processamento da Gold já tiver terminado.

Verificação local: `python -m unittest discover -s tests -v`.
