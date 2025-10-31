# test_client.py
from utils.dag_test_runner import DAGTestRunner

test_input = [
    {"id": 1, "amount": "100"},
    {"id": 2, "amount": "200"},
]

expected_output = [
    {"id": 1, "amount": "100", "amount_usd": 110.0},
    {"id": 2, "amount": "200", "amount_usd": 220.0},
]

runner = DAGTestRunner("dags.sales_ingest_dag", "dag")
runner.run(test_input=test_input, expected_output=expected_output)