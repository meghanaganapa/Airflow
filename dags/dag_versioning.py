from airflow.sdk import dag, task
from datetime import datetime
import logging

@dag(
    dag_id="versioned_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
)
def versioned_dag():
    @task.python
    def first_task():
        logging.info("This is the first task")

    @task.python
    def second_task():
        logging.info("This is the second task")

    @task.python
    def third_task():
        logging.info("This is the third task")
    
    @task.python
    def fourth_task():
        logging.info("This is the fourth task")

    first_task() >> second_task() >> third_task()>> fourth_task()

versioned_dag()
