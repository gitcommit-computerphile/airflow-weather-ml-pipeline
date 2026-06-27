"""
Custom Airflow Hook — extends BaseHook.

Concept: Hooks are the recommended way to encapsulate connection + API logic
so operators/tasks stay thin.  Any task can do:
    hook = OpenMeteoHook()
    data = hook.fetch_weather(lat, lon, tz)
"""
import requests
from airflow.hooks.base import BaseHook


class OpenMeteoHook(BaseHook):
    """Thin hook over the Open-Meteo HTTP API."""

    conn_name_attr  = "open_meteo_conn_id"
    default_conn_name = "open_meteo_api"
    conn_type       = "http"
    hook_name       = "Open-Meteo Weather API"

    def __init__(self, open_meteo_conn_id: str = "open_meteo_api") -> None:
        super().__init__()
        self.open_meteo_conn_id = open_meteo_conn_id

    # ── private helpers ───────────────────────────────────────────────────────

    def _base_url(self) -> str:
        conn = self.get_connection(self.open_meteo_conn_id)
        schema = conn.schema or "https"
        host   = conn.host   or "api.open-meteo.com"
        return f"{schema}://{host}"

    # ── public API ────────────────────────────────────────────────────────────

    def is_healthy(self) -> bool:
        """Quick liveness probe — used by the sensor task."""
        try:
            r = requests.get(
                f"{self._base_url()}/v1/forecast",
                params={"latitude": 51.5, "longitude": -0.12,
                        "daily": "temperature_2m_max", "forecast_days": 1},
                timeout=10,
            )
            return r.status_code == 200
        except Exception:
            return False

    def fetch_weather(
        self,
        latitude: float,
        longitude: float,
        timezone: str,
        past_days: int = 30,
    ) -> dict:
        """Fetch daily weather data and return the raw JSON dict."""
        r = requests.get(
            f"{self._base_url()}/v1/forecast",
            params={
                "latitude":      latitude,
                "longitude":     longitude,
                "daily":         "temperature_2m_max,temperature_2m_min,"
                                 "precipitation_sum,windspeed_10m_max",
                "past_days":     past_days,
                "forecast_days": 1,
                "timezone":      timezone,
            },
            timeout=30,
        )
        r.raise_for_status()
        return r.json()