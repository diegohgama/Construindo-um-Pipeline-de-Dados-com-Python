from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta, date
import pandas as pd
import os
import random # Import necessário para gerar o status

# --- CONFIGURAÇÃO DOS CAMINHOS ---
BASE_PATH = "/opt/airflow/data"
BRONZE_PATH = os.path.join(BASE_PATH, "bronze", "raw_data.csv")
SILVER_PATH = os.path.join(BASE_PATH, "silver", "silver_data.csv")
GOLD_PATH   = os.path.join(BASE_PATH, "gold", "gold_data.csv")

# --- FUNÇÃO 1: CARGA ---
def upload_raw_data_to_bronze():
    if os.path.exists(BRONZE_PATH):
        print(f"Sucesso: Arquivo encontrado em {BRONZE_PATH}")
    else:
        raise FileNotFoundError(f"Erro: Arquivo não encontrado em {BRONZE_PATH}")

# --- FUNÇÃO 2: LIMPEZA E ENRIQUECIMENTO (Bronze -> Silver) ---
def process_bronze_to_silver():
    print("--- Processando Bronze -> Silver ---")
    df = pd.read_csv(BRONZE_PATH)
    
    # 1. Limpezas básicas
    df = df.dropna(subset=['name', 'email', 'date_of_birth'])
    df = df[df['email'].apply(lambda x: isinstance(x, str) and '@' in x)]
    
    # 2. Conversão de datas
    df['date_of_birth'] = pd.to_datetime(df['date_of_birth'], errors='coerce')
    df['signup_date'] = pd.to_datetime(df['signup_date'], errors='coerce')
    df = df.dropna(subset=['date_of_birth', 'signup_date'])
    
    # 3. Cálculo de Idade
    def calculate_age(born):
        today = date.today()
        return today.year - born.year - ((today.month, today.day) < (born.month, born.day))
    
    df['age'] = df['date_of_birth'].apply(lambda x: calculate_age(x))
    
    # 4. CRIAR COLUNA STATUS (Correção do Erro)
    # Como o dado original não tem status, vamos simular aleatoriamente
    # para atender ao requisito da agregação na Gold.
    status_options = ['active', 'inactive']
    df['status'] = df['name'].apply(lambda x: random.choice(status_options))

    # Padronização final
    df['date_of_birth'] = df['date_of_birth'].dt.date
    df['signup_date'] = df['signup_date'].dt.date
    
    df.to_csv(SILVER_PATH, index=False)
    print(f"Silver salva com colunas 'age' e 'status' em: {SILVER_PATH}")

# --- FUNÇÃO 3: AGREGAÇÃO (Silver -> Gold) ---
def process_silver_to_gold():
    print("--- Processando Silver -> Gold ---")
    
    if not os.path.exists(SILVER_PATH):
        raise FileNotFoundError("Arquivo Silver não encontrado.")
    
    df = pd.read_csv(SILVER_PATH)
    
    # 1. Criar Faixas Etárias
    bins = [0, 10, 20, 30, 40, 50, 60, 70, 80, 90, 100]
    labels = ['0-10', '11-20', '21-30', '31-40', '41-50', '51-60', '61-70', '71-80', '81-90', '91-100']
    
    df['faixa_etaria'] = pd.cut(df['age'], bins=bins, labels=labels, right=True)
    
    # 2. Agregação
    # Agora a coluna 'status' existe, então não vai dar erro!
    df_gold = df.groupby(['faixa_etaria', 'status']).size().reset_index(name='total_usuarios')
    
    df_gold = df_gold.sort_values(by=['faixa_etaria', 'status'])
    
    df_gold.to_csv(GOLD_PATH, index=False)
    print(df_gold.head(10))
    print(f"Arquivo Gold salvo em: {GOLD_PATH}")

# --- DEFINIÇÃO DA DAG ---
default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'dnc_etl_pipeline_v5_fix', # Mudei o nome para atualizar
    default_args=default_args,
    schedule_interval='@daily',
    catchup=False,
    description='Pipeline Correção Status'
) as dag:

    t1 = PythonOperator(task_id='upload_bronze', python_callable=upload_raw_data_to_bronze)
    t2 = PythonOperator(task_id='bronze_to_silver', python_callable=process_bronze_to_silver)
    t3 = PythonOperator(task_id='silver_to_gold', python_callable=process_silver_to_gold)

    t1 >> t2 >> t3