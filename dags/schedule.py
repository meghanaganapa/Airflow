from airflow.decorators import dag, task
from datetime import datetime
import logging

@dag(
    dag_id="first_schedule_dag",
    start_date=datetime(2026, 2, 5),
    schedule="@daily",
    is_paused_upon_creation=False,
    catchup=True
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
