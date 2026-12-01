
from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
from datetime import datetime

with DAG(
    dag_id='DAG_GROUP_DEPENDENCIES',
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False
) as dag:

    with TaskGroup('group1') as tg1:

        task1 = EmptyOperator(task_id='task1')
        task2 = EmptyOperator(task_id='task2')
        task10 = EmptyOperator(task_id='task10')

        [task1, task2] >> task10

    with TaskGroup('group2') as tg2:

        task3 = EmptyOperator(task_id='task3')
        task4 = EmptyOperator(task_id='task4')

        task3 >> task4

    with TaskGroup('group3') as tg3:

        task5 = EmptyOperator(task_id='task5')
        task6 = EmptyOperator(task_id='task6')

        # Nested TaskGroup
        with TaskGroup('nested_group') as nested_tg:

            task7 = EmptyOperator(task_id='task7')
            task8 = EmptyOperator(task_id='task8')
            task9 = EmptyOperator(task_id='task9')

            task7 >> task8 >> task9



        task5 >> nested_tg >> task6

    # Cross-group dependency
    [tg1, tg2] >> tg3
