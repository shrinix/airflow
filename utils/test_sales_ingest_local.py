from airflow.models import DagBag, DagRun
from airflow.utils.state import State
from airflow.utils.session import provide_session

@provide_session
def run_test(session=None):
    # Load the DAG from Airflow’s DAG directory
    dagbag = DagBag()
    dag = dagbag.get_dag("sales_ingest_dag")

    # Create a DAG run with inline test data
    conf = {
        "filedata": "region,amount\nNA,1000\nEU,850",
        "test_mode": True
    }

    # Trigger a DAG run manually
    dagrun = dag.create_dagrun(
        run_id="manual_test_run",
        conf=conf,
        state=State.RUNNING,
        session=session
    )

    # Execute tasks one by one locally (bypassing the scheduler)
    for task in dag.tasks:
        ti = dagrun.get_task_instance(task.task_id)
        ti.task = task
        ti.run(ignore_ti_state=True)

    print("Test DAG completed successfully!")

if __name__ == "__main__":
    run_test()