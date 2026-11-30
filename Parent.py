from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


default_args = {
    "owner": "TEJA",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="MAIN_DAG",
    default_args=default_args,
    description="main_dag___",
    schedule="*/60 * * * *",  # Run daily every hour AM UTC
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

    process_c = TriggerDagRunOperator(
        task_id='trigger_child_dag',
        trigger_dag_id='CHILD_DAG'
    )

    end_task = BashOperator(
        task_id="cleanup",
        bash_command="echo 'All tasks finished!'",
    )

    # start_task runs first, then process_a and process_b run in parallel, followed by end_task
    start_task >> process_a >> process_b >> process_c >> end_task
