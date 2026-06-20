import pendulum
from airflow.sdk import dag, task

local_tz = pendulum.timezone('Asia/Bangkok')
@dag(
    schedule=['0 6 * * *'],
    start_date=pendulum.datetime(2026, 1, 1, tz=local_tz),
    catchup=False,
    tags=['daily_report'],
)
def abc_bank_pipeline():
    @task()
    def extract():
        print("Extracting data...")

    @task()
    def transform():
        print("Transforming data...")

    @task()
    def load():
        print("Loading data...")

    data = extract()
    transformed_data = transform(data)
    load(transformed_data)