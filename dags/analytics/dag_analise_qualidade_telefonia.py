from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import PythonOperator
from airflow.decorators import dag, task_group
from datetime import datetime, timedelta
from airflow.models import Variable
import pendulum
import pandas as pd
import logging
import requests
import os
import sys

# Define o fuso horário para São Paulo
local_tz = pendulum.timezone("America/Sao_Paulo")

def send_error_to_teams(context):
    """Envia notificação de erro para o Microsoft Teams"""
    try:
        TEAMS_WEBHOOK_URL = Variable.get("webhook_teams")
        execution_date = context['execution_date'].astimezone(local_tz).strftime('%Y-%m-%d %H:%M:%S')
        task_id = context['task_instance'].task_id
        exception = str(context.get('exception') or "Erro desconhecido")

        payload = {
            "type": "message",
            "attachments": [
                {
                    "contentType": "application/vnd.microsoft.card.adaptive",
                    "content": {
                        "type": "AdaptiveCard",
                        "body": [
                            {"type": "TextBlock", "text": f"🚨 Erro na DAG: {context['dag'].dag_id}"},
                            {"type": "TextBlock", "text": f"**DAG**: {context['dag'].dag_id}", "wrap": True},
                            {"type": "TextBlock", "text": f"**Task**: {task_id}", "wrap": True},
                            {"type": "TextBlock", "text": f"**Data/Hora**: {execution_date}", "wrap": True},
                            {"type": "TextBlock", "text": f"**Erro**: {exception}", "wrap": True}
                        ],
                        "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
                        "version": "1.2"
                    }
                }
            ]
        }

        response = requests.post(
            TEAMS_WEBHOOK_URL,
            json=payload,
            headers={'Content-Type': 'application/json'}
        )
        
        if response.status_code != 200:
            logging.error(f"Falha ao enviar para o Teams: {response.text}")
    except Exception as e:
        logging.error(f"Erro ao enviar notificação: {str(e)}")

default_args = {
    'owner': 'Lucas Santos',
    'depends_on_past': False,
    'start_date': datetime(2025, 8, 1, tzinfo=pendulum.timezone('America/Sao_Paulo')),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
    'execution_timeout': timedelta(hours=1),  # Timeout de 1 hora por tarefa
}

@dag(
    default_args=default_args,
    description='DAG que executa script preparatório para analise_qualidade_telefonia',
    schedule_interval='30 7 * * 1-5',
    catchup=False,
    on_failure_callback=send_error_to_teams,
)
def dag_analise_qualidade_telefonia():
    sys.path.append(os.path.dirname(os.path.abspath(__file__)))
    from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, RenderConfig
    from cosmos.profiles import RedshiftUserPasswordProfileMapping

    CONNECTION_ID = "redshift_conn"
    DB_NAME = Variable.get("db")
    SCHEMA_NAME = "public"
    ROOT_PATH = '/opt/airflow/dbt'
    DBT_PROJECT_PATH = f"{ROOT_PATH}/dbt_project_xpto"
    profile_config = ProfileConfig(
        profile_name="dbt_project_xpto",
        target_name=Variable.get("output_profile"),
        profile_mapping=RedshiftUserPasswordProfileMapping(
            conn_id=CONNECTION_ID,
            profile_args={"schema": SCHEMA_NAME},
        )
    )

    start_dag_analise_qualidade_telefonia = DummyOperator(
        task_id='start_dag_analise_qualidade_telefonia',
    )

    load_stgs_historico_ligacao = DbtTaskGroup(
        group_id="load_stgs_historico_ligacao",
        project_config=ProjectConfig(DBT_PROJECT_PATH),
        profile_config=profile_config,
        operator_args={
            "full_refresh": True,
            "vars": {"force_rebuild": True}
        },
        default_args={"retries": 2},
        render_config=RenderConfig(select=["tag:stgs_historico_ligacao"])
    )
    
    load_stg_ods_historico_ligacao = DbtTaskGroup(
        group_id="load_stg_ods_historico_ligacao",
        project_config=ProjectConfig(DBT_PROJECT_PATH),
        profile_config=profile_config,
        operator_args={
            "full_refresh": True,
            "vars": {"force_rebuild": True}
        },
        default_args={"retries": 2},
        render_config=RenderConfig(select=["stg_ods_historico_ligacao"])
    )

    end_dag_analise_qualidade_telefonia = DummyOperator(
        task_id='end_dag_analise_qualidade_telefonia',
    )
    

    # Encadeia as tarefas
    start_dag_analise_qualidade_telefonia >> load_stgs_historico_ligacao >> load_stg_ods_historico_ligacao >> end_dag_analise_qualidade_telefonia

dag = dag_analise_qualidade_telefonia()