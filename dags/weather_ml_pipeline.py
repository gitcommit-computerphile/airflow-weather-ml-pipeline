"""
Weather ML Pipeline
===================
Airflow / Astronomer concepts practised here
--------------------------------------------
  DAG definition     @dag decorator, default_args, schedule, catchup, tags
  TaskFlow API       @task, @task_group, @task.branch
  Dynamic mapping    fetch_weather_data.expand(city=cities)  — one task per city
  Sensors            HttpSensor (mode="reschedule") to probe API liveness
  XComs              implicit via TaskFlow return values
  Variables          Variable.get() for runtime config (threshold, city list)
  Assets             WEATHER_ASSET outlet  →  triggers weather_report_dag
  Branching          @task.branch routes good/poor model to different paths
  Trigger rules      TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS on summary task
  Callbacks          on_failure_callback, on_success_callback
  Custom hook        OpenMeteoHook used inside fetch_weather_data task
  Custom operator    SaveResultsOperator called at pipeline end

  NOTE: Airflow 3.x — Dataset renamed to Asset (airflow.sdk.Asset).
        sla / sla_miss_callback removed in Airflow 3.x.
"""
import logging
import os
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task, task_group
from airflow.models import Variable
from airflow.providers.http.sensors.http import HttpSensor
from airflow.utils.trigger_rule import TriggerRule

from include.helpers.datasets import (
    DATA_DIR,
    MODEL_DIR,
    PREDICTIONS_ASSET,
    WEATHER_ASSET,
)

log = logging.getLogger(__name__)


# ── Callbacks ─────────────────────────────────────────────────────────────────
def on_failure_callback(context: dict) -> None:
    ti = context["task_instance"]
    log.error(
        "FAILED  dag=%s  task=%s  run=%s",
        ti.dag_id, ti.task_id, context["run_id"],
    )


def on_success_callback(context: dict) -> None:
    log.info("SUCCESS dag=%s  run=%s", context["dag"].dag_id, context["run_id"])


# ── DAG ────────────────────────────────────────────────────────────────────────
@dag(
    dag_id="weather_ml_pipeline",
    schedule="@daily",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    tags=["ml", "weather", "training"],
    on_success_callback=on_success_callback,
    default_args={
        "owner": "mlops-team",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "email_on_failure": False,
        "email_on_retry": False,
        "execution_timeout": timedelta(minutes=20),
        "on_failure_callback": on_failure_callback,
    },
    doc_md=__doc__,
)
def weather_ml_pipeline():

    # ── 1. HttpSensor ──────────────────────────────────────────────────────────
    # mode="reschedule" frees the worker slot while waiting (vs "poke" which blocks).
    # Connection "open_meteo_api" set via .env:
    #   AIRFLOW_CONN_OPEN_METEO_API=https://api.open-meteo.com
    check_api = HttpSensor(
        task_id="check_api_health",
        http_conn_id="open_meteo_api",
        endpoint="/v1/forecast",
        request_params={
            "latitude": 51.5,
            "longitude": -0.12,
            "daily": "temperature_2m_max",
            "forecast_days": 1,
        },
        response_check=lambda r: r.status_code == 200,
        poke_interval=30,
        timeout=300,
        mode="reschedule",
    )

    # ── 2. Dynamic task mapping ────────────────────────────────────────────────
    # .expand() creates one task instance per city — Airflow runs them in parallel.
    @task(retries=3, retry_delay=timedelta(seconds=30))
    def fetch_weather_data(city: str) -> dict:
        """Fetch 30-day history + 1-day forecast for one city via the hook."""
        from plugins.weather_hook import OpenMeteoHook
        from include.helpers.weather_api import CITY_COORDS

        coords = CITY_COORDS[city]
        hook = OpenMeteoHook()
        raw = hook.fetch_weather(
            latitude  = coords["lat"],
            longitude = coords["lon"],
            timezone  = coords["timezone"],
            past_days = int(Variable.get("past_days", default_var="30")),
        )
        daily = raw["daily"]
        return {
            "city":          city,
            "dates":         daily["time"],
            "temp_max":      daily["temperature_2m_max"],
            "temp_min":      daily["temperature_2m_min"],
            "precipitation": daily["precipitation_sum"],
            "wind_max":      daily["windspeed_10m_max"],
        }

    # outlets=[WEATHER_ASSET] marks the asset as updated after this task succeeds,
    # which automatically triggers weather_report_dag.
    @task(outlets=[WEATHER_ASSET])
    def merge_city_data(all_city_data: list) -> str:
        """Flatten per-city dicts into one CSV and return the path."""
        import pandas as pd

        rows = []
        for city_data in all_city_data:
            for i, date in enumerate(city_data["dates"]):
                rows.append({
                    "city":          city_data["city"],
                    "date":          date,
                    "temp_max":      city_data["temp_max"][i],
                    "temp_min":      city_data["temp_min"][i],
                    "precipitation": city_data["precipitation"][i],
                    "wind_max":      city_data["wind_max"][i],
                })

        os.makedirs(DATA_DIR, exist_ok=True)
        path = f"{DATA_DIR}/weather_raw.csv"
        pd.DataFrame(rows).to_csv(path, index=False)
        log.info("Merged %d rows → %s", len(rows), path)
        return path

    # ── 3. Task Group: Preprocessing ──────────────────────────────────────────
    # @task_group groups tasks visually in the Airflow UI without changing logic.
    @task_group(group_id="preprocessing")
    def preprocessing_group(raw_path: str) -> str:

        @task()
        def clean_data(path: str) -> str:
            import pandas as pd

            df = pd.read_csv(path)
            df["date"] = pd.to_datetime(df["date"])
            df = df.dropna()
            for col in ("temp_max", "temp_min"):
                mu, sigma = df[col].mean(), df[col].std()
                df = df[df[col].between(mu - 4 * sigma, mu + 4 * sigma)]

            out = path.replace("_raw", "_clean")
            df.to_csv(out, index=False)
            log.info("clean_data: %d rows → %s", len(df), out)
            return out

        @task()
        def engineer_features(clean_path: str) -> str:
            import pandas as pd
            from include.helpers.ml_utils import engineer_features as _eng

            df  = pd.read_csv(clean_path)
            df  = _eng(df)
            out = clean_path.replace("_clean", "_features")
            df.to_csv(out, index=False)
            log.info("engineer_features: %d rows, %d cols → %s",
                     len(df), len(df.columns), out)
            return out

        return engineer_features(clean_data(raw_path))

    # ── 4. Task Group: Model Training ──────────────────────────────────────────
    @task_group(group_id="model_training")
    def model_training_group(features_path: str) -> dict:

        @task()
        def split_and_train(path: str) -> dict:
            import joblib
            import pandas as pd
            from sklearn.model_selection import train_test_split
            from include.helpers.ml_utils import FEATURE_COLS, build_pipeline

            df = pd.read_csv(path)
            feat_cols = [c for c in FEATURE_COLS if c in df.columns]
            X, y = df[feat_cols].values, df["target"].values

            X_train, X_test, y_train, y_test = train_test_split(
                X, y, test_size=0.2, random_state=42
            )
            pipe = build_pipeline()
            pipe.fit(X_train, y_train)

            os.makedirs(MODEL_DIR, exist_ok=True)
            model_path = f"{MODEL_DIR}/weather_rf.pkl"
            joblib.dump(pipe, model_path)

            test_path = f"{DATA_DIR}/test_split.csv"
            test_df = pd.DataFrame(X_test, columns=feat_cols)
            test_df["y_true"] = y_test
            test_df.to_csv(test_path, index=False)

            log.info("Model saved → %s", model_path)
            return {
                "model_path": model_path,
                "test_path":  test_path,
                "feat_cols":  feat_cols,
            }

        @task()
        def evaluate_model(train_result: dict) -> dict:
            import joblib
            import pandas as pd
            from include.helpers.ml_utils import compute_metrics

            pipe      = joblib.load(train_result["model_path"])
            test_df   = pd.read_csv(train_result["test_path"])
            feat_cols = train_result["feat_cols"]

            y_pred   = pipe.predict(test_df[feat_cols].values)
            y_true   = test_df["y_true"].values
            metrics  = compute_metrics(y_true, y_pred)
            metrics.update(train_result)

            log.info("Eval  RMSE=%.2f  MAE=%.2f  R²=%.3f",
                     metrics["rmse"], metrics["mae"], metrics["r2"])
            return metrics

        return evaluate_model(split_and_train(features_path))

    # ── 5. Branch: route on model quality ─────────────────────────────────────
    # @task.branch returns a task_id string; Airflow skips every other branch.
    @task.branch(task_id="check_model_quality")
    def check_model_quality(metrics: dict) -> str:
        threshold = float(Variable.get("model_rmse_threshold", default_var="5.0"))
        log.info("Quality check  RMSE=%.2f  threshold=%.2f",
                 metrics["rmse"], threshold)
        return "make_predictions" if metrics["rmse"] <= threshold else "notify_poor_model"

    # ── 6a. Good-model path ────────────────────────────────────────────────────
    @task(outlets=[PREDICTIONS_ASSET])
    def make_predictions(metrics: dict) -> list:
        import joblib
        import pandas as pd

        pipe      = joblib.load(metrics["model_path"])
        test_df   = pd.read_csv(metrics["test_path"])
        feat_cols = metrics["feat_cols"]

        y_pred = pipe.predict(test_df[feat_cols].values)
        y_true = test_df["y_true"].values

        records = [
            {"y_true": float(yt), "y_pred": float(yp),
             "rmse": metrics["rmse"], "mae": metrics["mae"], "r2": metrics["r2"]}
            for yt, yp in zip(y_true, y_pred)
        ]
        log.info("Generated %d predictions", len(records))
        return records

    # ── 6b. Poor-model path ────────────────────────────────────────────────────
    @task()
    def notify_poor_model(metrics: dict) -> None:
        log.warning(
            "Model quality BELOW threshold | RMSE=%.2f MAE=%.2f R²=%.3f — "
            "check data quality or tune hyperparameters.",
            metrics["rmse"], metrics["mae"], metrics["r2"],
        )

    # ── 7. Custom operator ─────────────────────────────────────────────────────
    # Traditional BaseOperator style — coexists with TaskFlow tasks.
    from plugins.weather_operator import SaveResultsOperator

    save_csv = SaveResultsOperator(
        task_id="save_predictions_csv",
        source_task_id="make_predictions",
        output_path=f"{DATA_DIR}/predictions.csv",
    )

    # ── 8. Summary ─────────────────────────────────────────────────────────────
    # NONE_FAILED_MIN_ONE_SUCCESS: runs when ≥1 upstream succeeded, 0 failed.
    # Handles the skipped branch gracefully.
    @task(trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    def pipeline_summary(metrics: dict) -> None:
        log.info(
            "Pipeline complete | RMSE=%.2f | MAE=%.2f | R²=%.3f | n=%d",
            metrics.get("rmse", -1), metrics.get("mae", -1),
            metrics.get("r2", -1),   metrics.get("n", -1),
        )

    # ── Wire everything together ───────────────────────────────────────────────
    cities = Variable.get(
        "weather_cities",
        default_var="London,New_York,Tokyo,Sydney,Paris",
    ).split(",")

    city_results  = fetch_weather_data.expand(city=cities)
    check_api >> city_results

    raw_path      = merge_city_data(city_results)
    features_path = preprocessing_group(raw_path)
    metrics       = model_training_group(features_path)

    branch      = check_model_quality(metrics)
    predictions = make_predictions(metrics)
    poor_notify = notify_poor_model(metrics)

    branch >> [predictions, poor_notify]
    predictions >> save_csv

    summary = pipeline_summary(metrics)
    [save_csv, poor_notify] >> summary


weather_ml_pipeline()