from airflow.decorators import dag
from airflow.operators.dummy import DummyOperator
from airflow.models import Variable
import pendulum
import logging
import os

local_tz = pendulum.timezone("America/Sao_Paulo")

def send_error_to_teams(context):
    """Envia notificação de erro para o Microsoft Teams"""
    import requests
    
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
                            {"type": "TextBlock", "size": "Large", "weight": "Bolder", "text": "🚨 Erro na DAG dag_dbt_cosmos.py"},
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

@dag(
    start_date=pendulum.datetime(2024, 1, 1, tz=local_tz),
    schedule_interval='0 7 * * 1-5',
    catchup=False,
    default_args={
        'owner': 'Tiago Chaves',
        'retries': 2,
        'retry_delay': pendulum.duration(minutes=5),
        'on_failure_callback': send_error_to_teams,
    }
)
def dag_dbt_cosmos():
    # Importar dentro da função para reduzir carga no DagBag
    from cosmos.operators import DbtRunOperator
    from cosmos.profiles import RedshiftUserPasswordProfileMapping
    from cosmos.config import ProfileConfig, ProjectConfig
    
    CONNECTION_ID = "redshift_conn"
    DB_NAME = Variable.get("db", default_var="")
    SCHEMA_NAME = "public"
    ROOT_PATH = '/opt/airflow/dbt'
    DBT_PROJECT_PATH = f"{ROOT_PATH}/dbt_project_xpto"

    # Configuração do perfil
    profile_config = ProfileConfig(
        profile_name="dbt_project_xpto",
        target_name=Variable.get("output_profile", default_var="dev"),
        profile_mapping=RedshiftUserPasswordProfileMapping(
            conn_id=CONNECTION_ID,
            profile_args={"schema": SCHEMA_NAME},
        )
    )
    
    # Tarefa inicial
    start_process = DummyOperator(task_id='start_process')
    
    # Tarefa final
    end_process = DummyOperator(task_id='end_process')

    # 1) Tarefas para carregar tabelas staging dimensionais
    load_staging_dim = DbtRunOperator(
        task_id="load_staging_dim",
        project_dir=DBT_PROJECT_PATH,
        profile_config=profile_config,
        full_refresh=True,
        select="tag:staging_dim",
        vars={"force_rebuild": True}
    )

    # 2) Tarefas para carregar tabelas staging fact
    load_staging_fact = DbtRunOperator(
        task_id="load_staging_fact",
        project_dir=DBT_PROJECT_PATH,
        profile_config=profile_config,
        full_refresh=True,
        select="tag:staging_fact",
        vars={"force_rebuild": True}
    )

    # 3) Tarefas para carregar dimensões
    load_dimensions = DbtRunOperator(
        task_id="load_dimensions",
        project_dir=DBT_PROJECT_PATH,
        profile_config=profile_config,
        full_refresh=True,
        select="tag:dimension",
        vars={"force_rebuild": True}
    )

    # 4) Tarefas para carregar tabela fato
    load_fact = DbtRunOperator(
        task_id="load_fact",
        project_dir=DBT_PROJECT_PATH,
        profile_config=profile_config,
        full_refresh=True,
        select="tag:fact",
        vars={"force_rebuild": True}
    )

    # 5) Tarefas para carregar tabela ODS
    load_ods_processos_para_campanha = DbtRunOperator(
        task_id="load_ods_processos_para_campanha",
        project_dir=DBT_PROJECT_PATH,
        profile_config=profile_config,
        full_refresh=True,
        vars={"force_rebuild": True},
        select=["ods_processos_liquido_a_receber", "ods_processos_para_campanha"]
    )

    # 6) Tarefas para carregar ods_contatos_leads_para_campanha
    load_ods_contatos_leads_para_campanha = DbtRunOperator( 
        task_id="load_ods_contatos_leads_para_campanha",
        project_dir=DBT_PROJECT_PATH,
        profile_config=profile_config,
        full_refresh=True,
        vars={"force_rebuild": True},
        select="ods_contatos_leads_para_campanha"
    )

    # 7) Tarefas para carregar ods_opera_protocoladas_comissao 
    load_ods_opera_protocoladas_comissao = DbtRunOperator( 
        task_id="load_ods_opera_protocoladas_comissao",
        project_dir=DBT_PROJECT_PATH,
        profile_config=profile_config,
        full_refresh=False,
        vars={"force_rebuild": True},
        select="ods_opera_protocoladas_comissao"
    )

    # 8) Tarefas para carregar ods_processos_documento
    load_ods_processos_documento = DbtRunOperator( 
        task_id="load_ods_processos_documento",
        project_dir=DBT_PROJECT_PATH,
        profile_config=profile_config,
        full_refresh=False,
        vars={"force_rebuild": True},
        select="ods_processos_documento"
    )
    
    # 9) Tarefas para carregar ods_opera_originacao
    load_ods_opera_originacao = DbtRunOperator( 
        task_id="load_ods_opera_originacao",
        project_dir=DBT_PROJECT_PATH,
        profile_config=profile_config,
        full_refresh=True,
        vars={"force_rebuild": True},
        select="ods_opera_originacao"
    )

    # Definir dependências
    start_process >> load_staging_dim >> load_staging_fact >> load_dimensions >> load_fact >> end_process
    load_staging_dim >> [
        load_ods_processos_para_campanha, 
        load_ods_contatos_leads_para_campanha,
        load_ods_opera_protocoladas_comissao, 
        load_ods_processos_documento, 
        load_ods_opera_originacao
    ] >> end_process

dag = dag_dbt_cosmos()