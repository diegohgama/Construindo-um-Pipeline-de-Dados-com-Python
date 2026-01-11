# 🚀 Pipeline de Engenharia de Dados (ETL) com Airflow e Docker

Este projeto implementa um pipeline de dados **ETL (Extract, Transform, Load)** completo utilizando a **Arquitetura Medalhão** (Bronze, Silver, Gold). O objetivo é ingerir dados brutos de usuários, realizar limpeza e enriquecimento, e entregar dados agregados para análise de negócio.

## 🛠️ Tecnologias Utilizadas

* **Apache Airflow:** Orquestração do fluxo de trabalho (DAGs).
* **Docker & Docker Compose:** Containerização do ambiente (isolamento e reprodução).
* **Python (Pandas):** Manipulação e transformação de dados.
* **PostgreSQL:** Banco de dados de metadados do Airflow.

## 🏗️ Arquitetura do Pipeline

O fluxo de dados segue as seguintes etapas:

1.  **Camada Bronze (Raw):** Ingestão do arquivo CSV bruto (`raw_data.csv`).
2.  **Camada Silver (Cleansed):**
    * Remoção de registros com campos essenciais nulos (Nome, Email, Data de Nascimento).
    * Validação de formato de e-mail (contém '@').
    * Cálculo da idade do usuário baseada na data de nascimento.
    * Criação de coluna simulada de `status` (active/inactive) para fins de agregação.
3.  **Camada Gold (Aggregated):**
    * Criação de Faixas Etárias (0-10, 11-20, etc.) usando *binning*.
    * Agrupamento e contagem de usuários por **Faixa Etária** e **Status**.
    * Geração de relatório final para consumo de dashboards.

## ⚙️ Como Executar o Projeto

### Pré-requisitos
* Docker e Docker Compose instalados.

### Passo a Passo

1.  **Clone o repositório e entre na pasta:**
    ```bash
    cd dnc_pipeline
    ```

2.  **Inicie o ambiente com Docker Compose:**
    Este comando irá baixar as imagens, construir o container e iniciar o Airflow em modo *standalone*.
    ```bash
    docker compose up -d --build
    ```

3.  **Obtenha a Senha de Acesso:**
    O Airflow gera uma senha aleatória na primeira execução. Para visualizá-la, execute:
    ```bash
    docker logs dnc_pipeline-airflow-1
    ```
    *Procure no log por algo como:* `User info: username | admin , password | XXXXX`

4.  **Acesse o Airflow:**
    * Abra o navegador em: [http://localhost:8080](http://localhost:8080)
    * Faça login com usuário `admin` e a senha recuperada no passo anterior.

5.  **Execute a DAG:**
    * Na lista de DAGs, procure por `dnc_etl_pipeline_v5_fix`.
    * Ative o botão "Toggle" (ON).
    * Clique no botão "Trigger DAG" (Play ▶️).

## 📂 Estrutura de Arquivos

```text
dnc_pipeline/
├── dags/
│   └── etl_pipeline.py    # Código Python da DAG e lógicas de transformação
├── data/
│   ├── bronze/            # Dados brutos (entrada)
│   ├── silver/            # Dados limpos e enriquecidos
│   └── gold/              # Dados agregados (saída final)
├── docker-compose.yaml    # Configuração dos serviços (Airflow, Postgres)
├── Dockerfile             # Customização da imagem do Airflow
└── requirements.txt       # Bibliotecas Python (pandas, etc.)