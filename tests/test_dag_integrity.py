"""
DAG integrity tests — run with:  astro dev pytest tests/
These catch import errors and basic structural issues before deployment.
"""
import pytest
from airflow.models import DagBag


@pytest.fixture(scope="module")
def dagbag():
    return DagBag(include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}, \
        f"DAG import errors: {dagbag.import_errors}"


def test_pipeline_dag_exists(dagbag):
    assert "weather_ml_pipeline" in dagbag.dags


def test_report_dag_exists(dagbag):
    assert "weather_report" in dagbag.dags


def test_pipeline_dag_tags(dagbag):
    dag = dagbag.dags["weather_ml_pipeline"]
    assert "ml" in dag.tags
    assert "weather" in dag.tags


def test_pipeline_catchup_disabled(dagbag):
    dag = dagbag.dags["weather_ml_pipeline"]
    assert dag.catchup is False


def test_pipeline_max_active_runs(dagbag):
    dag = dagbag.dags["weather_ml_pipeline"]
    assert dag.max_active_runs == 1


def test_pipeline_has_expected_tasks(dagbag):
    dag       = dagbag.dags["weather_ml_pipeline"]
    task_ids  = {t.task_id for t in dag.tasks}
    expected  = {
        "check_api_health",
        "fetch_weather_data",
        "merge_city_data",
        "check_model_quality",
        "make_predictions",
        "notify_poor_model",
        "save_predictions_csv",
        "pipeline_summary",
    }
    missing = expected - task_ids
    assert not missing, f"Missing tasks: {missing}"