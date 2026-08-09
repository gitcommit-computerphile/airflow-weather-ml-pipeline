# Weather ML Pipeline

An Airflow project that pulls live weather data for five cities, trains a model to predict tomorrow's max temperature, and triggers a reporting run when new data lands.

## What it does

Each day the pipeline checks Open Meteo is up, then fetches 30 days of temperature, precipitation, and wind data per city in parallel. Data is merged, cleaned, and turned into features — lagged temps, rolling averages, calendar fields with next day max temp as the target.

A RandomForest trains on an 80/20 split. If RMSE beats a configurable threshold, predictions get saved to CSV; otherwise the pipeline just logs a warning. Saving the merged data updates a shared Asset, which triggers a second DAG that summarizes the data per city and checks whether predictions came out.

No API key needed — cities, threshold, and lookback window are all Airflow Variables.

## Under the hood

API calls go through a custom Hook, saving results uses a custom Operator, preprocessing/training sit in task groups, and cities are fetched via dynamic task mapping — adding a sixth city is a Variable edit, not a DAG change.

## Running it

Needs the [Astro CLI](https://www.astronomer.io/docs/astro/cli/install-cli).

```bash
astro dev start
```

Opens Airflow at `http://localhost:8080` (admin/admin). Unpause `weather_ml_pipeline` — `weather_report` fires automatically once it finishes.

`.env`:

```
AIRFLOW_CONN_OPEN_METEO_API=https://api.open-meteo.com
AIRFLOW_VAR_WEATHER_CITIES=London,New_York,Tokyo,Sydney,Paris
AIRFLOW_VAR_MODEL_RMSE_THRESHOLD=5.0
AIRFLOW_VAR_PAST_DAYS=30
```

```bash
astro dev stop            # stop containers
astro dev restart         # restart after code changes
astro dev pytest tests/   # run DAG integrity tests
```