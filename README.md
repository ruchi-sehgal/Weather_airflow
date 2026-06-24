# Weather Airflow Pipeline

Hourly weather ingest pipeline built on **Astronomer Astro Runtime** (Apache Airflow).

Fetches current weather from the [Open-Meteo API](https://open-meteo.com) (free, no API key)
for any latitude/longitude, then upserts the result into a dedicated **PostgreSQL** database.
A freshness guard prevents duplicate API calls: if a record < 24 hours old already exists for
the same coordinates, the fetch is skipped automatically.

---

## Architecture

```
┌──────────────────────────────────────────────────────────┐
│                  Airflow (Astro Runtime)                  │
│                                                           │
│  Params / Variables                                       │
│  ┌──────────────┐                                         │
│  │ latitude     │──► init_db ──► check_freshness          │
│  │ longitude    │                    │                    │
│  └──────────────┘          fresh?   no                    │
│                            skip     │                     │
│                                     ▼                     │
│                             fetch_weather                  │
│                           (Open-Meteo API)                │
│                                     │                     │
│                                     ▼                     │
│                             upsert_weather                 │
│                           (PostgreSQL INSERT               │
│                            ON CONFLICT DO UPDATE)         │
│                                     │                     │
│                                     ▼                     │
│                           cleanup_old_data                 │
│                           (purge rows > 7 days)           │
└──────────────────────────────────────────────────────────┘
                                     │
                        ┌────────────▼────────────┐
                        │   PostgreSQL (port 5433) │
                        │   database: weather_db   │
                        │   table:    weather_data │
                        └─────────────────────────┘
```

---

## Prerequisites

| Tool | Version | Install |
|------|---------|---------|
| Docker Desktop | ≥ 4.x | [docs.docker.com](https://docs.docker.com/desktop/) |
| Astro CLI | ≥ 1.25 | `brew install astro` or [docs.astronomer.io](https://docs.astronomer.io/astro/cli/install-cli) |

---

## Quick Start

```bash
# 1. Clone the repo
git clone <repo-url>
cd Weather_airflow

# 2. Start the full stack (Airflow + weather_postgres)
astro dev start

# The first run will:
#   - Build the Docker image (≈ 2 min)
#   - Spin up Airflow webserver, scheduler, triggerer, and weather_postgres
#   - Load the connection and variables from airflow_settings.yaml automatically

# 3. Open the Airflow UI
open http://localhost:8080
# Default credentials: admin / admin

# 4. Trigger the DAG
#   Option A – use the default coordinates (London) from Airflow Variables:
#     Toggle the DAG on in the UI.
#
#   Option B – trigger with custom coordinates via the UI:
#     Click the ▶ "Trigger DAG w/ config" button and supply:
#     { "latitude": 40.7128, "longitude": -74.0060 }   # New York
```

---

## Configuration

### Default coordinates (Airflow Variables)

Edit `airflow_settings.yaml` before `astro dev start`, or update them live in
**Admin → Variables** in the Airflow UI:

| Variable | Default | Description |
|----------|---------|-------------|
| `default_latitude` | `51.5074` | Fallback latitude (London) |
| `default_longitude` | `-0.1278` | Fallback longitude (London) |

### Triggering for a different location

Use the Airflow UI **"Trigger DAG w/ config"** button or the CLI:

```bash
astro dev run dags trigger weather_ingest \
  --conf '{"latitude": 35.6762, "longitude": 139.6503}'   # Tokyo
```

### Credentials (`.env`)

```
WEATHER_DB_USER=weather_user
WEATHER_DB_PASSWORD=weather_pass
WEATHER_DB_NAME=weather_db
WEATHER_DB_PORT=5433
```

---

## PostgreSQL Schema

```sql
weather_data
├── id                   SERIAL PRIMARY KEY
├── latitude             DOUBLE PRECISION
├── longitude            DOUBLE PRECISION
├── observation_time     TIMESTAMPTZ          -- from the API
├── fetched_at           TIMESTAMPTZ          -- when the pipeline ran
├── temperature_c        DOUBLE PRECISION     -- °C at 2 m
├── feels_like_c         DOUBLE PRECISION     -- apparent temperature
├── humidity_pct         INTEGER              -- %
├── surface_pressure_hpa DOUBLE PRECISION     -- hPa
├── precipitation_mm     DOUBLE PRECISION     -- mm
├── wind_speed_kmh       DOUBLE PRECISION
├── wind_direction_deg   INTEGER              -- 0–360°
├── weather_code         INTEGER              -- WMO code
└── weather_description  TEXT                -- e.g. "Partly cloudy"
```

Unique constraint on `(latitude, longitude, observation_time)` ensures safe upserts.

---

## Querying the data

Connect to the weather DB from your host machine:

```bash
psql -h localhost -p 5433 -U weather_user -d weather_db
```

Useful queries:

```sql
-- Latest reading per location
SELECT latitude, longitude, observation_time, temperature_c, weather_description
FROM   weather_data
ORDER  BY observation_time DESC
LIMIT  10;

-- Check freshness
SELECT latitude, longitude, MAX(observation_time) AS latest,
       NOW() - MAX(observation_time) AS age
FROM   weather_data
GROUP  BY latitude, longitude;

-- All readings for a specific location today
SELECT *
FROM   weather_data
WHERE  latitude  BETWEEN 51.50 AND 51.52
  AND  longitude BETWEEN -0.14 AND -0.12
  AND  observation_time >= NOW() - INTERVAL '24 hours'
ORDER  BY observation_time DESC;
```

---

## Stopping the stack

```bash
astro dev stop        # stop containers (data persisted in Docker volume)
astro dev kill        # stop AND remove containers + volumes
```

---

## Project structure

```
Weather_airflow/
├── .astro/
│   └── config.yaml
├── dags/
│   └── weather_dag.py          # Main DAG (TaskFlow API)
├── include/
│   └── sql/
│       └── create_tables.sql   # Schema DDL (auto-run by Postgres on init)
├── plugins/                    # (empty – add custom Airflow plugins here)
├── tests/
├── Dockerfile                  # Astro Runtime base image
├── requirements.txt            # Python dependencies
├── airflow_settings.yaml       # Connections & Variables for local dev
├── docker-compose.override.yml # weather_postgres service
└── .env                        # DB credentials
```
