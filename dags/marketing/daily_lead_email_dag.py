import sys
import os
sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.models import Variable
from datetime import datetime, timedelta

from envio_email_comercial_leads_diario import main  # Importa a função `main`
import logging
import requests
import pendulum

local_tz = pendulum.timezone("UTC")


NOTIFICATION_WEBHOOK_URL = Variable.get("notification_webhook")


def send_error_notification(context):
    """Send error notification to notification service"""
    try:
        execution_date = context['execution_date'].astimezone(local_tz).strftime('%Y-%m-%d %H:%M:%S')
        task_id = context['task_instance'].task_id
        exception = str(context.get('exception') or "Unknown error")

        payload = {
            "type": "message",
            "attachments": [
                {
                    "contentType": "application/vnd.microsoft.card.adaptive",
                    "content": {
                        "type": "AdaptiveCard",
                        "body": [
                            {"type": "TextBlock", "size": "Large", "weight": "Bolder", "text": "🚨 Error in DAG daily_lead_email.py"},
                            {"type": "TextBlock", "text": f"**DAG**: {context['dag'].dag_id}", "wrap": True},
                            {"type": "TextBlock", "text": f"**Task**: {task_id}", "wrap": True},
                            {"type": "TextBlock", "text": f"**Date/Time**: {execution_date}", "wrap": True},
                            {"type": "TextBlock", "text": f"**Error**: {exception}", "wrap": True}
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

# Definir argumentos padrão da DAG
default_args = {
    'owner': 'Lucas Couto',
    'depends_on_past': False,
    'email': ['lucas.couto@xpto.com.br'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': send_error_to_teams,
}

# Criar a DAG
with DAG(
    'envio_email_comercial_diario',
    default_args=default_args,
    description='Executa o envio de email com indicadores sobre o estoque de leads diariamente',
    schedule_interval='0 9 * * *',  # Todos os dias às 09:00
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['comercial', 'email', 'diario'],
) as dag:

    # Tarefa para executar o script Python
    envio_email_task = PythonOperator(
        task_id='envio_email_leads',
        python_callable=main,  # Chama a função `main` diretamente
    )

    # Definir a ordem das tarefas
    envio_email_task
