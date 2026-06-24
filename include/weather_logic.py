"""
Pure business logic — no Airflow imports.

Keeping this file Airflow-free means it can be tested locally
with just pytest + requests, no Docker needed.
"""

from __future__ import annotations

from datetime import datetime, timezone

import requests

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"

WMO_DESCRIPTIONS: dict[int, str] = {
    0: "Clear sky",
    1: "Mainly clear",    2: "Partly cloudy",   3: "Overcast",
    45: "Foggy",          48: "Rime fog",
    51: "Light drizzle",  53: "Moderate drizzle", 55: "Dense drizzle",
    61: "Slight rain",    63: "Moderate rain",    65: "Heavy rain",
    71: "Slight snow",    73: "Moderate snow",    75: "Heavy snow",
    80: "Rain showers",   81: "Heavy showers",    82: "Violent showers",
    95: "Thunderstorm",   96: "Thunderstorm + hail", 99: "Thunderstorm + heavy hail",
}


def fetch_weather(lat: float, lon: float) -> dict:
    """Call Open-Meteo and return the raw API response."""
    response = requests.get(
        OPEN_METEO_URL,
        params={
            "latitude":      lat,
            "longitude":     lon,
            "current":       "temperature_2m,apparent_temperature,"
                             "relative_humidity_2m,surface_pressure,"
                             "precipitation,wind_speed_10m,"
                             "wind_direction_10m,weather_code",
            "timezone":      "UTC",
            "forecast_days": 1,
        },
        timeout=30,
    )
    response.raise_for_status()
    return response.json()


def transform_weather(raw: dict) -> dict:
    """Flatten the raw API response into a clean record ready for the database."""
    current      = raw["current"]
    weather_code = current.get("weather_code")

    return {
        "latitude":           raw["latitude"],
        "longitude":          raw["longitude"],
        "observation_time":   current["time"] + "+00:00",
        "fetched_at":         datetime.now(tz=timezone.utc).isoformat(),
        "temperature_c":      current.get("temperature_2m"),
        "feels_like_c":       current.get("apparent_temperature"),
        "humidity_pct":       current.get("relative_humidity_2m"),
        "pressure_hpa":       current.get("surface_pressure"),
        "precipitation_mm":   current.get("precipitation"),
        "wind_speed_kmh":     current.get("wind_speed_10m"),
        "wind_direction_deg": current.get("wind_direction_10m"),
        "weather_code":       weather_code,
        "weather_description": WMO_DESCRIPTIONS.get(weather_code, "Unknown"),
    }
