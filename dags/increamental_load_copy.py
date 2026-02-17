from airflow.sdk import dag,task
from pendulum import datetime
from airflow.timetables.trigger import CronTriggerTimetable

#special_dates=EventTimetable(event_dates=["2024-01-03","2024-01-05"])

@dag(
        schedule=CronTriggerTimetable("0 16 * * MON-FRI", timezone="UTC"),
        start_date=datetime(2024, 1, 1),
        end_date=datetime(2024, 1, 10),
        catchup=True
)

def special_dates_dag():
    @task.python
    def print_execution_date(**kwargs):
        execution_date=kwargs['execution_date']
        print(f"Executing task for date: {execution_date}")
    
    print_execution_date()

special_dates_dag()