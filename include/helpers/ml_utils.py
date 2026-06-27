"""
Pure ML helpers — no Airflow imports so they are unit-testable in isolation.
"""
import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestRegressor
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler


FEATURE_COLS = [
    "temp_max_lag_1", "temp_max_lag_2", "temp_max_lag_3", "temp_max_lag_7",
    "temp_min_lag_1", "temp_min_lag_2", "temp_min_lag_3", "temp_min_lag_7",
    "temp_max_roll3", "temp_max_roll7",
    "temp_range",
    "precipitation", "wind_max",
    "day_of_year", "month", "day_of_week",
]


def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    """Add lag/rolling/calendar features and a next-day temperature target."""
    df = df.copy()
    df["date"] = pd.to_datetime(df["date"])
    df = df.sort_values(["city", "date"]).reset_index(drop=True)

    for lag in [1, 2, 3, 7]:
        df[f"temp_max_lag_{lag}"] = df.groupby("city")["temp_max"].shift(lag)
        df[f"temp_min_lag_{lag}"] = df.groupby("city")["temp_min"].shift(lag)

    df["temp_max_roll3"] = df.groupby("city")["temp_max"].transform(
        lambda x: x.rolling(3, min_periods=1).mean()
    )
    df["temp_max_roll7"] = df.groupby("city")["temp_max"].transform(
        lambda x: x.rolling(7, min_periods=1).mean()
    )
    df["temp_range"]   = df["temp_max"] - df["temp_min"]
    df["day_of_year"]  = df["date"].dt.dayofyear
    df["month"]        = df["date"].dt.month
    df["day_of_week"]  = df["date"].dt.dayofweek

    # Target: next-day max temperature
    df["target"] = df.groupby("city")["temp_max"].shift(-1)
    return df.dropna(subset=["target"])


def build_pipeline() -> Pipeline:
    return Pipeline([
        ("scaler", StandardScaler()),
        ("rf", RandomForestRegressor(n_estimators=100, random_state=42, n_jobs=-1)),
    ])


def compute_metrics(y_true: np.ndarray, y_pred: np.ndarray) -> dict:
    return {
        "rmse": float(np.sqrt(mean_squared_error(y_true, y_pred))),
        "mae":  float(mean_absolute_error(y_true, y_pred)),
        "r2":   float(r2_score(y_true, y_pred)),
        "n":    int(len(y_true)),
    }