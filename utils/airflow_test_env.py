# tests/airflow_test_env.py
import os
from airflow.configuration import conf
from airflow.utils.db import initdb

def setup_ephemeral_airflow_env():
    airflow_home = os.path.abspath("./.airflow_test")
    os.environ["AIRFLOW_HOME"] = airflow_home
    os.makedirs(airflow_home, exist_ok=True)

    # Configure SQLite in-memory metadata DB
    conf.set("database", "sql_alchemy_conn", "sqlite:///:memory:")
    conf.set("core", "load_examples", "False")
    conf.set("core", "executor", "SequentialExecutor")

    # Initialize metadata tables
    initdb()
    return airflow_home