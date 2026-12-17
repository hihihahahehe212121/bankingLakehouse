
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable

from airflow.operators.python import PythonOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.oracle.hooks.oracle import OracleHook


ORACLE_CONN_ID = "oracle_ods"

WATERMARK_KEY = "ods_trigger_wf_last_process_dt"


def get_new_process_dt():

    oracle_hook = OracleHook(
        oracle_conn_id=ORACLE_CONN_ID
    )

    last_process_dt = Variable.get(
        WATERMARK_KEY,
        default_var="1900-01-01"
    )

    sql = """
        SELECT MAX(PROCESS_DT)
        FROM ODS.TRIGGER_WF
        WHERE PROCESS_DT > TO_DATE(:1, 'YYYY-MM-DD')
    """

    result = oracle_hook.get_first(
        sql,
        parameters=(last_process_dt,)
    )

    if not result or result[0] is None:
        raise ValueError("No new PROCESS_DT found")

    process_dt = result[0].strftime("%Y-%m-%d")

    return process_dt


def load_table(**context):

    process_dt = get_new_process_dt()

    print(f"New PROCESS_DT: {process_dt}")

    # TODO:
    # PipelineLoadTableToLakehouse cần được bổ sung
    # tham số process_dt và truyền xuống worker.
    from pipelines.PipelineLoadTableToLakehouse import (
        PipelineLoadTableToLakehouse
    )

    pipeline = PipelineLoadTableToLakehouse(
        source_table="YOUR_SCHEMA.YOUR_TABLE", #thay bàng function
        process_dt=process_dt
    )

    pipeline.run()

    # Chỉ cập nhật watermark sau khi pipeline thành công
    Variable.set(
        WATERMARK_KEY,
        process_dt
    )


with DAG(
    dag_id="dag_load_table",
    schedule="0 1 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=10)
    },
    tags=["lakehouse", "oracle"]
) as dag:

    wait_for_process_dt = SqlSensor(
        task_id="wait_for_new_process_dt",
        conn_id=ORACLE_CONN_ID,
        sql="""
            SELECT COUNT(*)
            FROM ODS.TRIGGER_WF
            WHERE PROCESS_DT > TO_DATE(
                '{{ var.value.ods_trigger_wf_last_process_dt | default("1900-01-01") }}',
                'YYYY-MM-DD'
            )
        """,
        mode="reschedule",
        poke_interval=300,
        timeout=21600
    )

    run_pipeline = PythonOperator(
        task_id="run_table_pipeline",
        python_callable=load_table
    )

    wait_for_process_dt >> run_pipeline

#SqlSensor: kiểm tra Oracle có PROCESS_DT mới chưa.
#PythonOperator: gọi hàm load_table().
#   - >>: quy định task nào chạy trước.
