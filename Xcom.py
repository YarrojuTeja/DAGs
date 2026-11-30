
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator


# TASK 1: EXTRACT AND PUSH DATA

def extract_data(**kwargs):

    ti = kwargs['ti']

    customer_count = 500

    print("Extracting customer data...")

    # Push data into XCom
    ti.xcom_push(
        key='customer_count',
        value=customer_count
    )

    print("Data pushed successfully")


# TASK 2: PULL AND TRANSFORM DATA

def transform_data(**kwargs):

    ti = kwargs['ti']

    # Pull data from Task 1
    count = ti.xcom_pull(
        task_ids='extract_task',
        key='customer_count'
    )

    print(f"Received customer count: {count}")

    # Business transformation
    processed_count = count - 20

    # Push transformed result
    ti.xcom_push(
        key='processed_count',
        value=processed_count
    )

    print("Transformation completed")


# TASK 3: PULL AND LOAD DATA

def load_data(**kwargs):

    ti = kwargs['ti']

    # Pull data from Task 2
    final_count = ti.xcom_pull(
        task_ids='transform_task',
        key='processed_count'
    )

    print(f"Loading {final_count} records")

    print("Data loaded successfully")


# DAG DEFINITION

with DAG(
    dag_id='Xcom_DAG',
    start_date=datetime(2026, 1, 1),
    schedule='@daily',
    catchup=False
) as dag:

    extract_task = PythonOperator(
        task_id='extract_task',
        python_callable=extract_data
    )

    transform_task = PythonOperator(
        task_id='transform_task',
        python_callable=transform_data
    )

    load_task = PythonOperator(
        task_id='load_task',
        python_callable=load_data
    )

    # Task dependencies
    extract_task >> transform_task >> load_task


