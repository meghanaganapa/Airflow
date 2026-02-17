from airflow.decorators import dag, task
from datetime import datetime
import logging

@dag(
    dag_id="XCOMS_auto_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
)
def first_dag():
    @task.python
    def first_task():
        logging.info("This is the first task")
        fetched_data={"data":[1,2,3,4,5]}
        return fetched_data

    @task.python
    def second_task(data: dict):
        fetched_data=data["data"]
        transformed_data=[x*2 for x in fetched_data]    
        logging.info(f"Transformed data: {transformed_data}")
        return {"transformed_data": transformed_data}

    @task.python
    def third_task(data: dict):
        load_data=data
        logging.info("This is the third task")
        return load_data

    first = first_task()
    second = second_task(first)
    third=third_task(second)

    

first_dag()
