from airflow.decorators import dag, task
from datetime import datetime
import logging

@dag(
    dag_id="XCOMS_kwargs_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
)
def first_dag():
    @task.python
    def first_task(**kwargs):
        ti=kwargs['ti']
        logging.info("This is the first task")
        fetched_data={"data":[1,2,3,4,5]}
        ti.xcom_push(key="return_result", value=fetched_data)
        

    @task.python
    def second_task(**kwargs):
        ti=kwargs['ti']
        fetched_data=ti.xcom_pull(task_ids="first_task", key="return_result")['data']
        transformed_data=[x*2 for x in fetched_data]    
        logging.info(f"Transformed data: {transformed_data}")
        ti.xcom_push(key="return_result", value=transformed_data)

    @task.python
    def third_task(**kwargs):
        ti=kwargs['ti']
        load_data=ti.xcom_pull(task_ids="second_task", key="return_result")
        logging.info("This is the third task")
        return load_data

    first = first_task()
    second = second_task()
    third=third_task()

    first >> second >> third     

    

first_dag()
