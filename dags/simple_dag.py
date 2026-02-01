from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime , timedelta 

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 3),
    "retries": 1,
}
with DAG(
    'simple_dag',
    default_args=default_args,
    description='Un exemple de DAG simple',    schedule_interval=None,
    catchup=False,
) as dag:

  def simple_task():
    print("Extraction de la donnée...")
    return 10  # On s'assure de renvoyer un chiffre

  def multiplication(ti):
    # On récupère la donnée de 'simple_task'
    chiffre_recupere = ti.xcom_pull(task_ids='simple_task')
    
    # Sécurité : on vérifie si on a bien reçu quelque chose
    if chiffre_recupere is None:
        raise ValueError("ERREUR : La tâche précédente n'a rien envoyé !")
    
    resultat = chiffre_recupere * 12
    print(f"Calcul : {chiffre_recupere} x 12 = {resultat}")
    return resultat
  def afficher_final(ti):
        # CORRECTION : l'ID de la tâche précédente est 'task_multiplier'
        resultat_final = ti.xcom_pull(task_ids='task_multiplier')
        print(f"--- RÉSULTAT FINAL : {resultat_final} ---")
  task_simple = PythonOperator(task_id='simple_task',
    python_callable=simple_task,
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


