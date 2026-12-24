"""Schedules for dbt. Any failed task writes a row to ops.alerts: that is the alerting."""
import os
from datetime import datetime, timedelta

import psycopg2
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG

DBT = ("cd /opt/dbt && /home/airflow/dbt-venv/bin/dbt {command} --profiles-dir /opt/dbt "
       "--target-path /tmp/dbt-target/{name} --log-path /tmp/dbt-logs/{name}")


def warehouse():
    return psycopg2.connect(host=os.environ["POSTGRES_HOST"], port=os.environ["POSTGRES_PORT"],
                            user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"],
                            dbname=os.environ["POSTGRES_DB"])


def execute(sql, params=None):
    conn = warehouse()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(sql, params)
    finally:
        conn.close()


def alert(context):
    ti = context["task_instance"]
    execute("insert into ops.alerts (source, message) values (%s, %s)",
            (f"{ti.dag_id}.{ti.task_id}", str(context.get("exception"))[:500]))


def record_build():
    execute("insert into ops.mart_builds (max_polled_at) "
            "select max(max_polled_at) from analytics.fct_station_hour having max(max_polled_at) is not null")


def dbt(task_id, command):
    return BashOperator(task_id=task_id, bash_command=DBT.format(command=command, name=task_id))


common = dict(start_date=datetime(2026, 1, 1), catchup=False, max_active_runs=1,
              default_args={"on_failure_callback": alert, "retries": 0,
                            "execution_timeout": timedelta(minutes=30)})

with DAG("dbt_incremental", schedule="*/5 * * * *", **common):
    dbt("dbt_run", "run") >> PythonOperator(task_id="record_build", python_callable=record_build)

# Freshness and tests are separate tasks so one failing does not hide the other.
with DAG("quality_checks", schedule="*/2 * * * *", **common):
    dbt("source_freshness", "source freshness")
    PythonOperator(task_id="dead_letter_check", python_callable=lambda: execute(
        "do $$ begin if exists (select 1 from raw.dead_letters where received_at > now() - interval '3 minutes') "
        "then raise exception 'new messages in the dead-letter topic'; end if; end $$"))

with DAG("dbt_tests", schedule="7,37 * * * *", **common):
    dbt("dbt_test", "test")

with DAG("daily_rollup", schedule="20 6 * * *", **common):
    dbt("rollup", "run --select dim_station mart_worst_stations mart_unusable_by_region_hour mart_contract_lens")

# Trigger by hand after data arrives later than late_arrival_minutes.
with DAG("backfill", schedule=None, **common):
    dbt("full_refresh", "run --full-refresh") >> PythonOperator(task_id="record_build", python_callable=record_build)
