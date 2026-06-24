"""
Weather ETL DAG  –  Extract → Transform → Load
===============================================
Pulls current weather from the Open-Meteo API for a given latitude/longitude,
normalises the response into a flat JSON record, and loads it into PostgreSQL.

Trigger with custom coordinates via the Airflow UI "Trigger DAG w/ config":
    { "latitude": 40.7128, "longitude": -74.0060 }

Or leave blank to use the Airflow Variables `default_latitude` / `default_longitude`.
"""

from __future__ import annotations

import logging
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

# Make the include/ folder importable inside Airflow workers
sys.path.insert(0, str(Path(__file__).parent.parent / "include"))

from weather_logic import fetch_weather, transform_weather  # noqa: E402

from airflow.decorators import dag, task
from airflow.models import Variable
from airflow.models.param import Param
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)

WEATHER_CONN_ID = "weather_postgres"


@dag(
    dag_id="weather_etl",
    description="Extract → Transform → Load weather data into PostgreSQL",
    schedule="@hourly",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "airflow",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["weather", "etl", "postgres"],
    params={
        "latitude": Param(
            default=None,
            type=["null", "number"],
            description="Latitude  (e.g. 51.5074). Falls back to Airflow Variable 'default_latitude'.",
        ),
        "longitude": Param(
            default=None,
            type=["null", "number"],
            description="Longitude (e.g. -0.1278). Falls back to Airflow Variable 'default_longitude'.",
        ),
    },
    doc_md=__doc__,
)
def weather_etl():

    @task(task_id="extract")
    def extract(**context) -> dict:
        """Call Open-Meteo API → return raw JSON (saved to XCom automatically)."""
        lat = context["params"].get("latitude") or float(
            Variable.get("default_latitude", default_var="51.5074")
        )
        lon = context["params"].get("longitude") or float(
            Variable.get("default_longitude", default_var="-0.1278")
        )
        raw = fetch_weather(lat, lon)
        log.info("Extracted: lat=%.4f lon=%.4f time=%s", lat, lon, raw["current"]["time"])
        return raw

    @task(task_id="transform")
    def transform(raw: dict) -> dict:
        """Flatten raw API response → clean record (saved to XCom automatically)."""
        record = transform_weather(raw)
        log.info("Transformed: temp=%.1f°C  %s", record["temperature_c"], record["weather_description"])
        return record

    @task(task_id="load")
    def load(record: dict) -> None:
        """Upsert the clean record into PostgreSQL."""
        hook = PostgresHook(postgres_conn_id=WEATHER_CONN_ID)
        hook.run(
            """
            INSERT INTO weather_data (
                latitude, longitude, observation_time, fetched_at,
                temperature_c, feels_like_c, humidity_pct, pressure_hpa,
                precipitation_mm, wind_speed_kmh, wind_direction_deg,
                weather_code, weather_description
            ) VALUES (
                %(latitude)s, %(longitude)s, %(observation_time)s, %(fetched_at)s,
                %(temperature_c)s, %(feels_like_c)s, %(humidity_pct)s, %(pressure_hpa)s,
                %(precipitation_mm)s, %(wind_speed_kmh)s, %(wind_direction_deg)s,
                %(weather_code)s, %(weather_description)s
            )
            ON CONFLICT (latitude, longitude, observation_time)
            DO UPDATE SET
                fetched_at          = EXCLUDED.fetched_at,
                temperature_c       = EXCLUDED.temperature_c,
                feels_like_c        = EXCLUDED.feels_like_c,
                humidity_pct        = EXCLUDED.humidity_pct,
                pressure_hpa        = EXCLUDED.pressure_hpa,
                precipitation_mm    = EXCLUDED.precipitation_mm,
                wind_speed_kmh      = EXCLUDED.wind_speed_kmh,
                wind_direction_deg  = EXCLUDED.wind_direction_deg,
                weather_code        = EXCLUDED.weather_code,
                weather_description = EXCLUDED.weather_description
            """,
            parameters=record,
        )
        log.info("Loaded: lat=%.4f lon=%.4f obs=%s", record["latitude"], record["longitude"], record["observation_time"])

    load(transform(extract()))


weather_etl()
