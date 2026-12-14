# ETL de usuários com Apache Airflow e Docker

Como os cadastros se distribuem por faixa etária e status? Uma [DAG diária](dnc_pipeline/dags/etl_pipeline.py) encadeia três tarefas em Python e entrega um CSV agregado com Pandas.

~~~mermaid
flowchart TD
  A[CSV de cadastros] --> B[Bronze — verificar arquivo]
  B --> C[Silver — limpar cadastros e calcular idade]
  C --> D[Gold — agrupar por faixa etária e status]
  D --> E[CSV com total de usuários por grupo]
~~~

## Contrato de dados

| Tarefa | Operação | Arquivo em `dnc_pipeline/data/` |
| --- | --- | --- |
| `upload_bronze` | Verifica se o arquivo de entrada existe | `bronze/raw_data.csv` |
| `bronze_to_silver` | Filtra registros incompletos, verifica a presença de @ no e-mail, converte datas e calcula idade | `silver/silver_data.csv` |
| `silver_to_gold` | Conta registros por faixa etária e status | `gold/gold_data.csv` |

**Limite da análise.** O status ativo ou inativo é simulado aleatoriamente a cada execução. A idade usa a data do processamento. O exemplo demonstra a orquestração e a agregação, sem medir atividade real de clientes.

## Execução local

Com Docker e Docker Compose instalados, execute na raiz do repositório após conferir o [arquivo de configuração](dnc_pipeline/docker-compose.yaml).

~~~sh
cd dnc_pipeline
docker compose up -d --build
docker compose ps
~~~

1. Confira se o CSV Bronze contém as colunas `name`, `email`, `date_of_birth` e `signup_date`. Use dados fictícios para os testes.
2. Acesse a interface conforme o [guia do ambiente](dnc_pipeline/README.md) e execute a DAG `dnc_etl_pipeline_v5_fix`. O agendamento é diário, com uma retentativa após cinco minutos e sem execução retroativa automática.
3. Confira as três tarefas na interface e abra o arquivo Gold. A soma de `total_usuarios` deve corresponder às linhas Silver com idade maior que zero e até 100 anos, intervalo coberto pela classificação atual.
4. Para encerrar o ambiente, execute `docker compose down` na pasta `dnc_pipeline`.

[Voltar ao portfólio](https://github.com/diegohgama)
