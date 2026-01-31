FROM apache/airflow:2.7.1-python3.9

USER airflow

RUN pip install --no-cache-dir apache-airflow-providers-http
