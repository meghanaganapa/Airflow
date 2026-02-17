from airflow.sdk import dag,task,asset
from pendulum import datetime
import os

@asset(

    schedule="@daily",
    uri="/opt/airflow/logs/data/data_processed.txt",
    name="process_data"
)

def process_data(self):
    os.makedirs(os.path.dirname(self.uri), exist_ok=True)

    with open(self.uri, "w") as f:
        f.write(f"Data processed at {datetime.now()}\n")

    print(f"Data processed and written to {self.uri}")