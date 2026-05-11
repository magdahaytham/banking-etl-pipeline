from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'Magda',
    'depends_on_past': False,
    'start_date': datetime(2026, 5, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2)
}

dag = DAG(
    'etl_pipeline',
    default_args=default_args,
    description='Extract >> Transform >> Load',
    schedule_interval='@daily',    # 2:00 AM daily with egypt timezone
    catchup=False,
    tags=['etl', 'pipeline']
)

# Task 1: Extract (Local → HDFS Bronze)
extract = BashOperator(
    task_id='extract_local_to_hdfs',
    bash_command='docker exec spark-jupyter bash -c "cd /opt/airflow/spark_jobs && spark-submit --master local[*] e_extract.py"',
    dag=dag
)

# Task 2: Transform (Bronze → Gold Star Schema)
transform = BashOperator(
    task_id='transform_bronze_to_gold',
    bash_command='docker exec spark-jupyter bash -c "cd /opt/airflow/spark_jobs && spark-submit --master local[*] t_transform.py"',
    dag=dag
)

# Task 3: Load (Gold → Snowflake)
load = BashOperator(
    task_id='load_gold_to_snowflake',
    bash_command='docker exec spark-jupyter bash -c "cd /opt/airflow/spark_jobs && spark-submit --master local[*] --packages net.snowflake:snowflake-jdbc:3.13.33,net.snowflake:spark-snowflake_2.12:3.1.8 l_load.py"',
    dag=dag
)

extract >> transform >> load
