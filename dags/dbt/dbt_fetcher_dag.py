from airflow.operators.bash import BashOperator
from airflow.models import Variable
from airflow import DAG
from airflow.utils.dates import days_ago

args = {
    'owner': 'Wolbert Lima',
    'depends_on_past': False
}

folders = ['dbt', 'planning', 'quality']

with DAG(dag_id='dbt_fetcher',
         default_args=args,
         schedule_interval='*/5 * * * *',
         tags=['arquitetura','wolbert.lima'],
         start_date=days_ago(0),
         catchup=False,
         is_paused_upon_creation=False) as dag:

    airflow_bucket = Variable.get('airflow_bucket_dbt')
    airflow_home = '/opt/airflow/dbt'

    log_files = BashOperator(
        task_id="log_files",
        bash_command="ls -lahR /opt/airflow",
        dag=dag
    )

    sync_dbt = BashOperator(task_id="folder",
                         bash_command=f"aws s3 sync {airflow_bucket} {airflow_home} --include '*' --exclude '.gitkeep'",
                         dag=dag)

    log_dbt_files = BashOperator(
        task_id="log_dbt_files",
        bash_command=f"ls -lahR {airflow_home}",
        dag=dag
    )

    log_files >> sync_dbt >> log_dbt_files