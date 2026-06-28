from datetime import timedelta
import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.email import send_email
import logging

def success_log(context):
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    run_id = context['run_id']
    date_time = context['ts']
    date = context['ds']

    logging.info(f'Airflow run succeeded on {date}')
    logging.info(f'DAG: {dag_id}')
    logging.info(f'Task: {task_id}')
    logging.info(f'Run: {run_id}')
    logging.info(f'Execution Time: {date_time}')

def failure_log(context):
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    run_id = context['run_id']
    date_time = context['ts']
    date = context['ds']

    logging.info(f'Airflow run failed on {date}')
    logging.info(f'DAG: {dag_id}')
    logging.info(f'Task: {task_id}')
    logging.info(f'Run: {run_id}')
    logging.info(f'Execution Time: {date_time}')
    logging.error(f"Error: {context.get('exception')}")

local_tz=pendulum.timezone('Asia/Bangkok')
default_args = {
    'owner': 'data_team',
    'retries': 1,                            
    'retry_delay': timedelta(minutes=10),
    'email': ['wongsatorn.kosiyakul@gmail.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'on_success_callback': success_log,
    'on_failure_callback': failure_log,
}
with DAG(
    dag_id='abc_bank_pipeline',
    schedule='0 6 * * *', #'45 19 * * *'
    start_date=pendulum.datetime(2026,1,1,tz=local_tz),
    catchup=False,
    tags=['daily_report'],
    default_args=default_args,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
) as dag:
    run_pipeline = BashOperator(
        task_id='run_mart_pipeline',
        # bash_command='python /opt/airflow/python/pipeline.py --run_date {{ ds }}',
        # bash_command='python /opt/airflow/python/pipeline.py --run_date 2025-02-04',
        bash_command='python /opt/airflow/spark/spark_pipeline.py --run_date 2025-02-01',
    )