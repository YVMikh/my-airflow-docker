-- Export Open-Meteo raw data from PostgreSQL for BigQuery.
-- Validation period: October 2026 (UTC).
-- Include one additional hour for hourly flux alignment.
-- Column order must match almaty_weather_openmeteo_hourly.json.
-- Preserve UTC timestamps with microsecond precision.

select
    to_char(
        weather_time,
        'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'
    ) as weather_time,
    model,
    temperature_c,
    humidity_percent,
    wind_speed_ms,
    wind_direction_deg,
    precipitation_mm,
    snowfall_cm,
    surface_pressure_hpa,
    cloud_cover_percent,
    shortwave_radiation_wm2,
    grid_lat,
    grid_lon,
    grid_elevation_m,
    load_run_id,
    to_char(
        loaded_at at time zone 'UTC',
        'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'
    ) as loaded_at
from public.almaty_weather_openmeteo_hourly
where weather_time >= timestamp '2026-10-01 00:00:00'
    and weather_time <= timestamp '2026-11-01 00:00:00'
order by weather_time, model;