"""
Weather Report DAG
==================
Concepts practised
------------------
  Data-aware scheduling  schedule=[WEATHER_ASSET] — triggers automatically
                         when weather_ml_pipeline updates the asset
  BashOperator           traditional operator alongside TaskFlow
  @task                  simple TaskFlow task

  NOTE: Airflow 3.x — Dataset renamed to Asset (airflow.sdk.Asset).
"""
import logging
import os

import pendulum
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator

from include.helpers.datasets import DATA_DIR, WEATHER_ASSET

log = logging.getLogger(__name__)


@dag(
    dag_id="weather_report",
    schedule=[WEATHER_ASSET],          # data-aware: runs when WEATHER_ASSET updates
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    tags=["reporting", "weather"],
    default_args={"owner": "mlops-team", "retries": 1},
)
def weather_report():

    # ── BashOperator ───────────────────────────────────────────────────────────
    # Classic operator style — no @task decorator.
    # Shows TaskFlow and classic operators coexisting in the same DAG.
    check_file = BashOperator(
        task_id="check_raw_file_exists",
        bash_command=f"test -f {DATA_DIR}/weather_raw.csv && echo 'found' || exit 1",
    )

    @task()
    def generate_report() -> str:
        import pandas as pd

        df = pd.read_csv(f"{DATA_DIR}/weather_raw.csv")
        df["date"] = pd.to_datetime(df["date"])

        lines = ["=== Weather Report ==="]
        for city, grp in df.groupby("city"):
            latest = grp.sort_values("date").iloc[-1]
            lines.append(
                f"  {city:10s}  latest={latest['date'].date()}"
                f"  max={latest['temp_max']:.1f}°C"
                f"  min={latest['temp_min']:.1f}°C"
                f"  precip={latest['precipitation']:.1f}mm"
            )

        report = "\n".join(lines)
        log.info("\n%s", report)

        out = f"{DATA_DIR}/report.txt"
        with open(out, "w") as f:
            f.write(report)
        return out

    @task()
    def check_predictions_ready() -> bool:
        path   = f"{DATA_DIR}/predictions.csv"
        exists = os.path.exists(path)
        log.info("predictions.csv exists: %s", exists)
        return exists

    check_file >> generate_report() >> check_predictions_ready()


weather_report()