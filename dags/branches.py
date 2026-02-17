from airflow.decorators import dag, task
from datetime import datetime
import logging

@dag(
    dag_id="branches_dag",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
)
def first_dag():
    @task.python
    def first_task(**kwargs):
        logging.info("This is the first task")
        ti=kwargs['ti']
        fetched_data={"api_extracted_data":[1,2,3],
                      "db_extracted_data":[4,5,6],
                      "s3_extracted_data":[7,8,9],
                      "weekend_flag": False}
        ti.xcom_push(key="return_result", value=fetched_data)

    @task.python
    def transform_task_api(**kwargs):
        ti=kwargs['ti']
        ap_extracted_data=ti.xcom_pull(task_ids="first_task", key="return_result")['api_extracted_data']
        transformed_api_data=[i*2 for i in ap_extracted_data]
        ti.xcom_push(key="return_result", value=transformed_api_data)


    @task.python
    def transform_task_db(**kwargs):
        ti=kwargs['ti']
        db_extracted_data=ti.xcom_pull(task_ids="first_task", key="return_result")['db_extracted_data']
        transformed_db_data=[i*10 for i in db_extracted_data]
        ti.xcom_push(key="return_result", value=transformed_db_data)

    @task.python
    def transform_task_s3(**kwargs):
        ti=kwargs['ti']
        s3_extracted_data=ti.xcom_pull(task_ids="first_task", key="return_result")['s3_extracted_data']
        transformed_s3_data=[i*100 for i in s3_extracted_data]
        ti.xcom_push(key="return_result", value=transformed_s3_data)
    
    @task.branch
    def decider_task(**kwargs):
        ti=kwargs['ti']
        weekend=ti.xcom_pull(task_ids="first_task", key="return_result")['weekend_flag']
        if weekend:
            return "no_load_task"
        else:
            return "load_task"    
    @task.bash
    def load_task(**kwargs):
        logging.info("This is the load task")
        api_data=kwargs['ti'].xcom_pull(task_ids="transform_task_api", key="return_result")
        db_data=kwargs['ti'].xcom_pull(task_ids="transform_task_db", key="return_result")
        s3_data=kwargs['ti'].xcom_pull(task_ids="transform_task_s3", key="return_result")
        logging.info(f"API data: {api_data}")
        logging.info(f"DB data: {db_data}")  
        logging.info(f"S3 data: {s3_data}") 
        return "echo 'Loading completed'" 

    @task.bash
    def no_load_task(**kwargs):
        logging.info("No loading executed on weekends")
        return "echo 'No loading executed on weekends'"

        


    first_task() >> [transform_task_api(), transform_task_db(), transform_task_s3()] >> decider_task() >> [load_task(), no_load_task()]
first_dag()
