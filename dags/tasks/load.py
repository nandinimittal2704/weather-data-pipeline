# dags/tasks/load.py

import json
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

BUCKET_NAME = "airflow-s3-bucket-v1"

def load_raw_to_s3(data):
    s3 = S3Hook(aws_conn_id="aws_default")
    s3.load_string(
        string_data=json.dumps(data),
        key="raw/weather.json",
        bucket_name=BUCKET_NAME,
        replace=True
    )

def load_processed_to_s3(data):
    s3 = S3Hook(aws_conn_id="aws_default")
    s3.load_string(
        string_data=json.dumps(data),
        key="processed/weather_clean.json",
        bucket_name=BUCKET_NAME,
        replace=True
    )
