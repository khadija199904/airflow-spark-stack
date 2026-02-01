from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 3),
    "retries": 1,
}
dag = DAG(
    'simple_dag',
    default_args=default_args,
    description='Un exemple de DAG simple',    schedule_interval=None,
    catchup=False,
)

def my_simple_task():
    print("Hello AIRFLOW : Exécutee de ma tâche simple")


def multiplication(ti):
    chiffre_recupere = ti.xcom_pull(task_ids='task_extraire')
    resultat = chiffre_recupere * 12
    print(f"Le résultat de {chiffre_recupere} x 12 est {resultat}")
    return resultat

def afficher_final(ti):
    resultat_final = ti.xcom_pull(task_ids='task_multiplier')
    print(f"--- RÉSULTAT FINAL : {resultat_final} ---")

task_simple = PythonOperator(task_id='simple_task',
    python_callable=my_simple_task,
    dag=dag,) 


task_multiplier = PythonOperator(
        task_id='task_multiplier',
        python_callable=multiplication
    )

    
task_afficher = PythonOperator(
        task_id='task_afficher',
        python_callable=afficher_final
    )

    
task_simple >> task_multiplier >> task_afficher


