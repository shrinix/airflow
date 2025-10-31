from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

def extract_sales(data, context):
    if context.get("test_mode"):
        return data  # test mode skips file reads
    raise NotImplementedError("Prod mode not implemented yet")

def transform_sales(data, context):
    return [
        {**row, "amount_usd": float(row["amount"]) * 1.1}
        for row in data
    ]

def load_sales(data, context):
    if context.get("test_mode"):
        return data  # test mode returns transformed data
    raise NotImplementedError("Prod mode not implemented yet")

with DAG("sales_ingest_dag", start_date=datetime(2024, 1, 1), schedule=None) as dag:
    t1 = PythonOperator(task_id="extract", python_callable=extract_sales)
    t2 = PythonOperator(task_id="transform", python_callable=transform_sales)
    t3 = PythonOperator(task_id="load", python_callable=load_sales)
    t1 >> t2 >> t3