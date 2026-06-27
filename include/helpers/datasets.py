"""
Shared Asset URIs — import from here in both DAGs so there is
one source of truth and no cross-DAG file imports.

Airflow 3.x renamed Dataset → Asset  (airflow.sdk.Asset).
"""
import os
from airflow.sdk import Asset

_AIRFLOW_HOME = os.environ.get("AIRFLOW_HOME", "/usr/local/airflow")
DATA_DIR  = f"{_AIRFLOW_HOME}/data"
MODEL_DIR = f"{_AIRFLOW_HOME}/models"

WEATHER_ASSET     = Asset(f"file://{DATA_DIR}/weather_raw.csv")
PREDICTIONS_ASSET = Asset(f"file://{DATA_DIR}/predictions.csv")