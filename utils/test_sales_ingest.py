# tests/test_sales_ingest.py
import io, pandas as pd
from tests.airflow_test_env import setup_ephemeral_airflow_env
from tests.dag_test_runner import DAGTestRunner
from tests.test_output_validator import OutputValidator

def test_sales_ingest_functional_and_regression():
    setup_ephemeral_airflow_env()
    runner = DAGTestRunner("dags/sales_ingest_dag.py")

    # --- Step 1: Provide inline sample data ---
    conf = {
        "filedata": "region,amount\nNA,1000\nEU,850\nAPAC,950"
    }

    # --- Step 2: Run the DAG ---
    dagrun = runner.run(conf=conf)

    # --- Step 3: Get transformed output ---
    ti = dagrun.get_task_instance("transform_sales")
    df_json = ti.xcom_pull(task_ids="transform_sales")
    df_actual = pd.read_json(io.StringIO(df_json))

    # --- Step 4: Validate output against expected ---
    success = OutputValidator.compare(
        df_actual,
        "tests/expected_outputs/sales_ingest_expected.csv"
    )

    assert success, "Transformed output does not match expected results"