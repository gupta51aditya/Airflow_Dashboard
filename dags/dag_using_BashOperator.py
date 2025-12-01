from airflow import DAG
from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator  

default_args={
    'owner':'Aditya',
    'retries':5,
    'retry_delay':timedelta(minutes=2)
}

with DAG(
    dag_id='dag_using_BashOperator_V1',
    default_args=default_args,
    description='This is our first dag',
    start_date=datetime(2025,10,1,2),
    schedule='@daily'
) as dag:
    task1 = BashOperator(
        task_id='first_task',
        bash_command="echo Hi, This is the first task!"
    )

    task2 = BashOperator(
        task_id='second_task',
        bash_command="echo Hi, This is the second task!"
    )

    task3 = BashOperator(
        task_id='third_task',
        bash_command="echo Hi, This is the third task!"
    )

    task4 = BashOperator(
        task_id='fourth_task',
        bash_command="echo Hi, This is the fourth task!"
    )

    task5 = BashOperator(
        task_id='fifth_task',
        bash_command="echo Hi, This is the fifth task!"
    )

    #Task dependency method 1
    task1.set_downstream(task2)

    #Task dependency method 2
    task1 >> task3

    #Task dependency method 3
    task3 >> [task4, task5]