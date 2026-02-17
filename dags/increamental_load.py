from airflow.sdk import dag,task
from pendulum import datetime
from airflow.timetables.interval import CronDataIntervalTimetable


@dag(
        schedule=CronDataIntervalTimetable("@daily",timezone="UTC"),
        start_date=datetime(2024, 1, 1),
        end_date=datetime(2024, 1, 10),
        catchup=True
)
def incremental_load():
    @task.python
    def increamental_data_fetch(**kwargs):
        date_interval_start=kwargs['data_interval_start']
        date_interval_end=kwargs['data_interval_end']
        print(f"Fetching data from {date_interval_start} to {date_interval_end}")
        
    @task.bash
    def increamental_data_process():
        return "echo 'Processing incremental data from the last 24 hours ending at {{data_interval_end}}'"
    
    fetch_task=increamental_data_fetch()
    process_task=increamental_data_process()
    fetch_task >> process_task

incremental_load()
