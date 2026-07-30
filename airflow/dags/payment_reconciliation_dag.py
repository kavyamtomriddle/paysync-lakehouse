from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime, timedelta

# 1. Define robust retry logic for transient network/Kafka failures
default_args = {
    'owner': 'data_engineering',
    'depends_on_past': False, # Allow next micro-batch to run even if previous failed
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=2),
}

# 2. Instantiate the DAG with a 5-minute micro-batch schedule
with DAG(
    'paysync_medallion_pipeline',
    default_args=default_args,
    description='Orchestrates the Bronze, Silver, and Gold Hudi layers for PaySync',
    schedule_interval='*/5 * * * *', 
    start_date=datetime(2026, 7, 30),
    catchup=False, # Prevents Airflow from running hundreds of backfill jobs on startup
    tags=['paysync', 'streaming', 'hudi'],
) as dag:

    # Task 1: Ingest raw Kafka stream to Bronze Hudi table
    bronze_ingest = SparkSubmitOperator(
        task_id='run_bronze_ingest',
        application='/opt/airflow/spark_jobs/bronze_ingest.py',
        conn_id='spark_default',
        name='paysync_bronze_ingest',
        conf={'spark.master': 'spark://spark-master:7077'},
        verbose=False,
    )

    # Task 2: Perform CDC and upsert to Silver Hudi table
    silver_cdc_upsert = SparkSubmitOperator(
        task_id='run_silver_cdc_upsert',
        application='/opt/airflow/spark_jobs/silver_cdc_upsert.py',
        conn_id='spark_default',
        name='paysync_silver_cdc',
        conf={'spark.master': 'spark://spark-master:7077'},
        verbose=False,
    )

    # Task 3: Aggregate settlement metrics into Gold Hudi table
    gold_aggregate = SparkSubmitOperator(
        task_id='run_gold_aggregate',
        application='/opt/airflow/spark_jobs/gold_aggregate.py',
        conn_id='spark_default',
        name='paysync_gold_aggregate',
        conf={'spark.master': 'spark://spark-master:7077'},
        verbose=False,
    )

    # 3. Define the Medallion dependency graph
    bronze_ingest >> silver_cdc_upsert >> gold_aggregate