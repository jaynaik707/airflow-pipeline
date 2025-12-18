from airflow.sdk import dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk.bases.sensor import PokeReturnValue
from airflow.providers.postgres.hooks.postgres import PostgresHook
import requests
import urllib3

# Disable SSL warnings for corporate networks
urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)



@dag
def user_processing():
    """
    DAG to process user data in PostgreSQL.
    """
    create_table = SQLExecuteQueryOperator(
        task_id="create_table",
        conn_id="postgres",
        sql="""
        CREATE TABLE IF NOT EXISTS users (
            id INT, 
            first_name VARCHAR(255), 
            last_name VARCHAR(255), 
            email VARCHAR(255),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        """,
    )

    @task.sensor(poke_interval=30, timeout=300)
    def is_api_available():
        # Disable SSL verification for corporate networks with SSL inspection
        response = requests.get(
            "https://raw.githubusercontent.com/marclamberti/datasets/refs/heads/main/fakeuser.json",
            verify=False  # ← Bypass SSL certificate verification
        )
        print(response.status_code)
        if response.status_code == 200:
            condition = True
            fake_user = response.json()
        else:
            condition = False
            fake_user = None
        return PokeReturnValue(is_done=condition, xcom_value=fake_user)

    @task
    def extract_user(fake_user):
        print(fake_user)
        return {
            "id": fake_user["id"],
            "first_name": fake_user["personalInfo"]["firstName"],
            "last_name": fake_user["personalInfo"]["lastName"],
            "email": fake_user["personalInfo"]["email"],
        }

    @task
    def process_user(user_info):
        import csv
        from datetime import datetime

        # user_info = {
        #     "id": 123,
        #     "first_name": "John",
        #     "last_name": "Doe",
        #     "email": "john.doe@example.com",
        # }
        user_info["created_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        with open("/tmp/user_info.csv", "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=user_info.keys())
            writer.writeheader()
            writer.writerow(user_info)


    @task
    def store_user():
        hook = PostgresHook(postgres_conn_id="postgres")
        hook.copy_expert(
            sql="""
            COPY users FROM STDIN WITH CSV HEADER
            """,
            filename="/tmp/user_info.csv",
        )

    process_user(extract_user(create_table >> is_api_available())) >> store_user()
#                                                                              ^^
#                                                                              Add these!
user_processing()


