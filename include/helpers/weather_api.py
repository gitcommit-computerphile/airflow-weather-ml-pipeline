"""
Thin wrapper around the Open-Meteo REST API (free, no key needed).
Imported inside task functions to avoid serialisation issues.
"""
import requests

# Hardcoded coords so we avoid a geocoding API dependency
CITY_COORDS: dict[str, dict] = {
    "London":   {"lat": 51.5074,  "lon": -0.1278,   "timezone": "Europe/London"},
    "New_York": {"lat": 40.7128,  "lon": -74.0060,  "timezone": "America/New_York"},
    "Tokyo":    {"lat": 35.6762,  "lon": 139.6503,  "timezone": "Asia/Tokyo"},
    "Sydney":   {"lat": -33.8688, "lon": 151.2093,  "timezone": "Australia/Sydney"},
    "Paris":    {"lat": 48.8566,  "lon": 2.3522,    "timezone": "Europe/Paris"},
}

BASE_URL = "https://api.open-meteo.com/v1/forecast"


def fetch_city_weather(city: str, past_days: int = 30) -> dict:
    """Return {city, dates, temp_max, temp_min, precipitation, wind_max}."""
    if city not in CITY_COORDS:
        raise ValueError(f"Unknown city '{city}'. Available: {list(CITY_COORDS)}")

    coords = CITY_COORDS[city]
    resp = requests.get(
        BASE_URL,
        params={
            "latitude":     coords["lat"],
            "longitude":    coords["lon"],
            "daily":        "temperature_2m_max,temperature_2m_min,precipitation_sum,windspeed_10m_max",
            "past_days":    past_days,
            "forecast_days": 1,
            "timezone":     coords["timezone"],
        },
        timeout=30,
    )
    resp.raise_for_status()
    daily = resp.json()["daily"]
    return {
        "city":          city,
        "dates":         daily["time"],
        "temp_max":      daily["temperature_2m_max"],
        "temp_min":      daily["temperature_2m_min"],
        "precipitation": daily["precipitation_sum"],
        "wind_max":      daily["windspeed_10m_max"],
    }