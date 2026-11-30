from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

default_args = {
    "owner": "TEJA",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="CHILD_DAG",
    default_args=default_args,
    description="child_dag",
    schedule="0 6 * * *",  # Run daily at 6:00 AM UTC
    start_date=datetime(2025, 1, 1),
    catchup=False,
) as dag:

    start_task = BashOperator(
        task_id="print_start_date",
        bash_command="date",
    )

    process_a = BashOperator(
        task_id="run_script_a",
        bash_command="echo 'Processing dataset A' && sleep 2",
    )

    process_b = BashOperator(
        task_id="run_script_b",
        bash_command="echo 'Processing dataset B' && sleep 2",
    )

    end_task = BashOperator(
        task_id="cleanup",
        bash_command="echo 'All tasks finished!'",
    )

    # start_task runs first, then process_a and process_b run in parallel, followed by end_task
    start_task >> [process_a, process_b] >> end_task
