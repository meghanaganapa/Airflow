from airflow.decorators import dag, task
from datetime import datetime
import logging

@dag(
    dag_id="first_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
)
def first_dag():
    @task.python
    def first_task():
        logging.info("This is the first task")

    @task.python
    def second_task():
        logging.info("This is the second task")

    @task.python
    def third_task():
        logging.info("This is the third task")

    first_task() >> second_task() >> third_task()

first_dag()
