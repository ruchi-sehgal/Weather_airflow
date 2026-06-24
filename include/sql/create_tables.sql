CREATE TABLE IF NOT EXISTS weather_data (
    id                  SERIAL           PRIMARY KEY,
    latitude            DOUBLE PRECISION NOT NULL,
    longitude           DOUBLE PRECISION NOT NULL,
    observation_time    TIMESTAMPTZ      NOT NULL,
    fetched_at          TIMESTAMPTZ      NOT NULL DEFAULT NOW(),
    temperature_c       DOUBLE PRECISION,
    feels_like_c        DOUBLE PRECISION,
    humidity_pct        INTEGER,
    pressure_hpa        DOUBLE PRECISION,
    precipitation_mm    DOUBLE PRECISION,
    wind_speed_kmh      DOUBLE PRECISION,
    wind_direction_deg  INTEGER,
    weather_code        INTEGER,
    weather_description TEXT,

    CONSTRAINT uq_weather_location_time UNIQUE (latitude, longitude, observation_time)
);

CREATE INDEX IF NOT EXISTS idx_weather_location
    ON weather_data (latitude, longitude);

CREATE INDEX IF NOT EXISTS idx_weather_observation_time
    ON weather_data (observation_time DESC);
