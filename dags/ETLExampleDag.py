"""
## ETL example Dag

This Dag is a first easy example
"""

from airflow.sdk import dag, task, task_group
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.bash import BashOperator
from pendulum import datetime, duration


@dag(
    start_date=datetime(2025, 4, 22),
    schedule="0 * * * *",
    doc_md=__doc__,
    default_args={
        "owner": "Universidad",
        "retries": 3,
        "retry_delay": duration(seconds=5),
    },
    tags=["example", "etl"],
    is_paused_upon_creation=True,
)
def example_dag_pipeline():
    start = EmptyOperator(task_id="start")
    stop = EmptyOperator(task_id="stop")
#decorator:envolver la fumcion con instrucciones ya programadas
    #context manager
    @task
    def load_warehouse():
        return "Data loaded"

    @task
    def generate_report():
        print("Proceso terminado")

    # Dependencias
    start >> load_warehouse() >> generate_report() >> stop


# Instantiate the Dag
example_dag_pipeline()