from datetime import timedelta
import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.email import send_email

def success_email(context):
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    run_id = context['run_id']
    date_time = context['ts']
    date = context['ds']

    subject = f'Airflow run succeeded on {date}'
    body = f"""
    <b>DAG: {dag_id}</b>
    <b>Task: {task_id}</b>
    <b>Run: {run_id}</b>
    <b>Execution Time: {date_time}</b>
    """
    send_email(to='wongsatorn.kosiyakul@gmail.com', subject=subject, html_content=body)

def failure_email(context):
    dag_id = context['dag'].dag_id
    task_id = context['task_instance'].task_id
    run_id = context['run_id']
    date_time = context['ts']
    date = context['ds']

    subject = f"Airflow DAG {dag_id} - Task {task_id} Failed"
    body = f"""
    <b>DAG: {dag_id}</b>
    <b>Task: {task_id}</b>
    <b>Run: {run_id}</b>
    <b>Execution Time: {date_time}</b>
    <b>Error: {context.get('exception')}</b>
    """
    send_email(to='wongsatorn.kosiyakul@gmail.com', subject=subject, html_content=body)

local_tz=pendulum.timezone('Asia/Bangkok')
default_args = {
    'owner': 'data_team',
    'retries': 2,                            
    'retry_delay': timedelta(minutes=10),
    'email': ['wongsatorn.kosiyakul@gmail.com'],
    'email_on_failure': False,
    'email_on_retry': False,
    'on_success_callback': success_email,
    'on_failure_callback': failure_email,
}
with DAG(
    dag_id='abc_bank_pipeline',
    schedule=['0 6 * * *'],
    start_date=pendulum.datetime(2026,1,1,tz=local_tz),
    catchup=False,
    tags=['daily_report'],
    default_args=default_args,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
) as dag:
    run_pipeline = BashOperator(
        task_id='run_mart_pipeline',
        bash_command='python ../python/pipeline.py --run_date {{ ds }}',
    )