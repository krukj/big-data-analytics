import json

import pytest

pytestmark = pytest.mark.integration

LOAD_DAG = (
    "import json; from airflow.models import DagBag; "
    "dag = DagBag('/opt/airflow/dags', include_examples=False)"
    ".get_dag('retrain_model'); "
)


def test_dag_file_imports_without_errors(airflow):
    """Verify Airflow parses the retrain_model DAG file without import errors.

    Steps:
    1. Run airflow dags list-import-errors -o json in the scheduler container.
    Expected:
    - No import error refers to the retrain_model DAG file.
    """
    output = airflow("dags", "list-import-errors", "-o", "json")
    errors = json.loads(output) if output.strip() and output.strip() != "[]" else []
    assert not [e for e in errors if "retrain_model" in e.get("filepath", "")], output


def test_dag_has_one_task_without_retries(scheduler_python):
    """Verify retrain_model has a single task that is not repeated after a failure.

    Steps:
    1. Load the DAG with DagBag inside the scheduler container.
    2. Print the number of retries of each task.
    Expected:
    - The only task is retrain_model and it has 0 retries.
    """
    output = scheduler_python(
        LOAD_DAG + "print(json.dumps({t.task_id: t.retries for t in dag.tasks}))"
    )
    assert json.loads(output.strip().splitlines()[-1]) == {"retrain_model": 0}


def test_dag_runs_twice_a_day_one_run_at_a_time(scheduler_python):
    """Verify retraining runs twice a day and never twice in parallel.

    Steps:
    1. Load the DAG with DagBag inside the scheduler container.
    2. Print its schedule, max_active_runs and catchup.
    Expected:
    - The schedule is 8:00 and 20:00 UTC and max_active_runs is 1.
    - catchup is off, so missed runs are not all repeated.
    """
    output = scheduler_python(
        LOAD_DAG
        + "print(json.dumps([dag.schedule_interval, dag.max_active_runs, dag.catchup]))"
    )
    assert json.loads(output.strip().splitlines()[-1]) == ["0 8,20 * * *", 1, False]


def test_retraining_code_is_available_in_airflow(scheduler_python):
    """Verify the code imported by the task exists in the scheduler container.

    Steps:
    1. Import ModelRetrainer inside the scheduler container and print its name.
    Expected:
    - The import succeeds and ModelRetrainer is printed.
    """
    output = scheduler_python(
        "from big_data_analytics.batch_layer.retrain_model import ModelRetrainer; "
        "print(ModelRetrainer.__name__)"
    )
    assert output.strip().splitlines()[-1] == "ModelRetrainer"
