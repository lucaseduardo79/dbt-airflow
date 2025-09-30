from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
import pendulum
import logging
import requests

local_tz = pendulum.timezone("America/Sao_Paulo")

TEAMS_WEBHOOK_URL = Variable.get("webhook_teams")

def send_error_to_teams(context):
    """Envia notificação de erro para o Microsoft Teams"""
    try:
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
                            {"type": "TextBlock", "size": "Large", "weight": "Bolder", "text": "🚨 Erro na DAG sync_dbt_s3.py"},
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

with DAG(
    dag_id="dbt_s3_sync",
    start_date=datetime(2023, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args={
        "owner": "Eric Ferreira",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        'on_failure_callback': send_error_to_teams,
    },
    tags=["dbt", "s3", "eric.oliveira"],
) as dag:

    # Garante que o diretório exista
    preparar_dir = BashOperator(
        task_id="preparar_diretorio_dbt",
        bash_command="""
        set -euo pipefail
        DBT_DIR=/opt/airflow/dbt/dbt_project_xpto
        mkdir -p "$DBT_DIR"
        """
    )

    # Sincronizar S3 → /opt/airflow/dbt/dbt_project_xpto,
    # trazendo somente novos/alterados e removendo locais que não existem mais no S3
    sync_s3 = BashOperator(
        task_id="sync_s3_awscli",
        bash_command="""
        aws s3 sync \
        {{ var.value.airflow_bucket_base }}/dbt/dbt_project_xpto \
        /opt/airflow/dbt/dbt_project_xpto \
        --delete
        """
    )
    
    # limpar_target = BashOperator(
    #     task_id="limpar_diretório_target",
    #     bash_command="rm -rf /opt/airflow/dbt/dbt_project_xpto/target"
    # )

    preparar_dir >> sync_s3 ##>> limpar_target
