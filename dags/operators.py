from airflow.sdk import dag, task
from datetime import datetime
from airflow.operators.bash import BashOperator
import logging

@dag(
    dag_id="bash_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
)
def bash_dag():
    @task.python
    def first_task():
        logging.info("This is the first task")

    @task.python
    def second_task():
        logging.info("This is the second task")
    
    @task.bash
    def run_after_loop() -> str:
        return "echo https://airflow.apache.org/"
    
    run_this = BashOperator(
    task_id="run_after_loop",
    bash_command="echo https://airflow.apache.org/",
    )


    first_task() >> second_task() >> run_after_loop()>> run_this



bash_dag()