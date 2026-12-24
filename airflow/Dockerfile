FROM apache/airflow:3.3.2-python3.12
# dbt lives in its own environment so its dependencies cannot clash with Airflow's
RUN python -m venv /home/airflow/dbt-venv \
 && /home/airflow/dbt-venv/bin/pip install --no-cache-dir dbt-core==1.12.8 dbt-postgres==1.11.0
