# dags/weather_dag.py

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
from tasks.extract import extract_weather
from tasks.transform import transform_data
from tasks.load import load_raw_to_s3, load_processed_to_s3

def _extract(**context):
    data = extract_weather()
    context["ti"].xcom_push(key="raw_data", value=data)

def _transform(**context):
    raw = context["ti"].xcom_pull(key="raw_data")
    processed = transform_data(raw)
    context["ti"].xcom_push(key="processed_data", value=processed)

def _load_raw(**context):
    data = context["ti"].xcom_pull(key="raw_data")
    load_raw_to_s3(data)

def _load_processed(**context):
    data = context["ti"].xcom_pull(key="processed_data")
    load_processed_to_s3(data)

with DAG(
    dag_id="weather_data_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["elt", "weather", "api"]
) as dag:

    extract = PythonOperator(
        task_id="extract",
        python_callable=_extract
    )

    load_raw = PythonOperator(
        task_id="load_raw",
        python_callable=_load_raw
    )

    transform = PythonOperator(
        task_id="transform",
        python_callable=_transform
    )

    load_processed = PythonOperator(
        task_id="load_processed",
        python_callable=_load_processed
    )

    extract >> load_raw >> transform >> load_processed
