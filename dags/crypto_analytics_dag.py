from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago
from datetime import timedelta

with DAG(
    dag_id='crypto_analysis_pipeline',
    start_date=days_ago(1),
    schedule_interval='*/6 * * * *',
    catchup=False,
    default_args={
        'owner': 'airflow',
        'depends_on_past': False,
        'retries': 1,
        'retry_delay': timedelta(minutes=2),
    },
    tags=['crypto', 'analytics'],
) as dag:

    run_analytics = BashOperator(
        task_id='run_crypto_analytics',
        bash_command='python /opt/airflow/project/spark_streaming/analytics.py',
    )

    run_analytics
