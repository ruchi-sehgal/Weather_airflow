"""
Tests for the Weather ETL pipeline
====================================
Tests only import weather_logic.py — no Airflow, no Docker needed.
Run with:   pytest tests/test_weather_dag.py -v
"""

import sys
import os
from unittest.mock import MagicMock, patch

import pytest

# Point Python at the include/ folder so we can import weather_logic
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "include"))
from weather_logic import fetch_weather, transform_weather, WMO_DESCRIPTIONS


# ── Shared fake API response ──────────────────────────────────────────────────

FAKE_API_RESPONSE = {
    "latitude": 51.5,
    "longitude": -0.12,
    "current": {
        "time": "2024-06-01T12:00",
        "temperature_2m": 18.5,
        "apparent_temperature": 16.2,
        "relative_humidity_2m": 72,
        "surface_pressure": 1013.2,
        "precipitation": 0.0,
        "wind_speed_10m": 14.4,
        "wind_direction_10m": 270,
        "weather_code": 2,
    },
}


# ─────────────────────────────────────────────────────────────────────────────
# TEST 1 · EXTRACT  (fetch_weather)
# ─────────────────────────────────────────────────────────────────────────────

class TestExtract:

    def _fake_get(self):
        """Return a fake requests.Response that looks like the real API."""
        mock_resp = MagicMock()
        mock_resp.json.return_value = FAKE_API_RESPONSE
        mock_resp.raise_for_status.return_value = None
        return mock_resp

    def test_returns_raw_api_data(self):
        """fetch_weather() should return whatever the API gives back."""
        with patch("requests.get", return_value=self._fake_get()):
            result = fetch_weather(51.5, -0.12)
        assert result == FAKE_API_RESPONSE

    def test_correct_coordinates_sent_to_api(self):
        """fetch_weather() must pass the right lat/lon to the API."""
        with patch("requests.get", return_value=self._fake_get()) as mock_get:
            fetch_weather(40.71, -74.00)
        sent = mock_get.call_args[1]["params"]
        assert sent["latitude"]  == 40.71
        assert sent["longitude"] == -74.00

    def test_result_has_required_keys(self):
        """Raw result must contain latitude, longitude, and current block."""
        with patch("requests.get", return_value=self._fake_get()):
            result = fetch_weather(51.5, -0.12)
        assert "latitude"  in result
        assert "longitude" in result
        assert "current"   in result

    def test_api_error_raises_exception(self):
        """If the API is down, fetch_weather() should raise — not silently fail."""
        bad_resp = MagicMock()
        bad_resp.raise_for_status.side_effect = Exception("HTTP 500")
        with patch("requests.get", return_value=bad_resp):
            with pytest.raises(Exception, match="HTTP 500"):
                fetch_weather(51.5, -0.12)


# ─────────────────────────────────────────────────────────────────────────────
# TEST 2 · TRANSFORM  (transform_weather)
# ─────────────────────────────────────────────────────────────────────────────

class TestTransform:

    def test_all_columns_present(self):
        """Every column the database expects must be in the transformed record."""
        record = transform_weather(FAKE_API_RESPONSE)
        for key in [
            "latitude", "longitude", "observation_time", "fetched_at",
            "temperature_c", "feels_like_c", "humidity_pct", "pressure_hpa",
            "precipitation_mm", "wind_speed_kmh", "wind_direction_deg",
            "weather_code", "weather_description",
        ]:
            assert key in record, f"Missing column: {key}"

    def test_temperature_mapped_correctly(self):
        """temperature_2m from API must become temperature_c in the record."""
        record = transform_weather(FAKE_API_RESPONSE)
        assert record["temperature_c"] == 18.5

    def test_weather_description_resolved(self):
        """weather_code 2 should resolve to 'Partly cloudy'."""
        record = transform_weather(FAKE_API_RESPONSE)
        assert record["weather_description"] == "Partly cloudy"

    def test_unknown_weather_code_falls_back(self):
        """An unrecognised WMO code must return 'Unknown', not crash."""
        raw = {**FAKE_API_RESPONSE,
               "current": {**FAKE_API_RESPONSE["current"], "weather_code": 999}}
        record = transform_weather(raw)
        assert record["weather_description"] == "Unknown"

    def test_observation_time_has_timezone(self):
        """observation_time must include +00:00 so Postgres knows it is UTC."""
        record = transform_weather(FAKE_API_RESPONSE)
        assert "+00:00" in record["observation_time"]

    def test_coordinates_pass_through(self):
        """Latitude and longitude must be kept exactly as the API returned them."""
        record = transform_weather(FAKE_API_RESPONSE)
        assert record["latitude"]  == 51.5
        assert record["longitude"] == -0.12

    def test_missing_precipitation_does_not_crash(self):
        """If the API omits precipitation, transform should store None, not crash."""
        raw = {**FAKE_API_RESPONSE,
               "current": {k: v for k, v in FAKE_API_RESPONSE["current"].items()
                           if k != "precipitation"}}
        record = transform_weather(raw)
        assert record["precipitation_mm"] is None

    def test_wmo_descriptions_dict_not_empty(self):
        """The WMO lookup table must have entries so descriptions work."""
        assert len(WMO_DESCRIPTIONS) > 0
        assert WMO_DESCRIPTIONS[0] == "Clear sky"
