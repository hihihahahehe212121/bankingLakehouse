
from datetime import timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from pipelines.PipelineLoadFlatFileToLakehouse import (
    PipelineLoadFlatFileToLakehouse
)


BUCKET = "dl-bronze"
PREFIX = "flatfile/new/"
PROCESSED_PREFIX = "flatfile/processed/"

AWS_CONN_ID = "minio_conn"


def process_new_files():

    s3_hook = S3Hook(aws_conn_id=AWS_CONN_ID)

    files = s3_hook.list_keys(
        bucket_name=BUCKET,
        prefix=PREFIX
    ) or []

    for file_key in files:

        if file_key.endswith("/"):
            continue

        file_name = file_key.split("/")[-1]
        file_type = file_name.split(".")[-1].lower()

        target_table = f"silver.{file_name.rsplit('.', 1)[0].lower()}"

        bronze_file_path = f"s3a://{BUCKET}/{file_key}"

        print(f"Processing file: {file_key}")

        pipeline = PipelineLoadFlatFileToLakehouse(
            bronze_file_path=bronze_file_path,
            target_table=target_table,
            file_type=file_type,
            isMode="overwrite"
        )

        # Chỉ move file khi pipeline thành công
        pipeline.run()

        s3 = s3_hook.get_conn()

        processed_key = (
            PROCESSED_PREFIX + file_name
        )

        s3.copy_object(
            Bucket=BUCKET,
            CopySource={
                "Bucket": BUCKET,
                "Key": file_key
            },
            Key=processed_key
        )

        s3.delete_object(
            Bucket=BUCKET,
            Key=file_key
        )

        print(f"Completed: {file_name}")


with DAG(
    dag_id="dag_load_flat_file",
    schedule="@hourly",
    start_date=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5)
    },
    tags=["lakehouse", "flat-file"]
) as dag:

    wait_for_new_file = S3KeySensor(
        task_id="wait_for_new_file",
        bucket_name=BUCKET,
        bucket_key=f"{PREFIX}*",
        wildcard_match=True,
        aws_conn_id=AWS_CONN_ID,
        poke_interval=60,
        timeout=3600,
        mode="reschedule"
    )

    load_flat_file = PythonOperator(
        task_id="load_flat_file",
        python_callable=process_new_files
    )

    wait_for_new_file >> load_flat_file
