{#
    Open-Meteo weather, one row per hour (UTC) and model. All loaded models are kept
    (ecmwf_ifs is the primary one, the choice is made in the intermediate layer via
    var('primary_weather_model')). Only renaming and type casting happens here.

    Meaning of values (Open-Meteo): temperature, humidity, wind and pressure are instantaneous values at
    the timestamp; precipitation, snowfall and shortwave radiation are a sum or mean over the PRECEDING hour.
#}

select
    cast(weather_time as timestamp) as measured_at,
    model,
    {{ weather_numeric('temperature_c', 7, 2) }} as temperature_c,
    {{ weather_numeric('humidity_percent', 6, 2) }} as humidity_percent,
    {{ weather_numeric('wind_speed_ms', 6, 2) }} as wind_speed_ms,
    {{ weather_numeric('wind_direction_deg', 6, 2) }} as wind_direction_deg,
    {{ weather_numeric('precipitation_mm', 7, 2) }} as precipitation_mm,
    {{ weather_numeric('snowfall_cm', 7, 2) }} as snowfall_cm,
    {{ weather_numeric('surface_pressure_hpa', 7, 2) }} as surface_pressure_hpa,
    {{ weather_numeric('cloud_cover_percent', 6, 2) }} as cloud_cover_percent,
    {{ weather_numeric('shortwave_radiation_wm2', 7, 2) }} as shortwave_radiation_wm2,
    {{ weather_numeric('grid_lat', 8, 4) }} as grid_lat,
    {{ weather_numeric('grid_lon', 8, 4) }} as grid_lon,
    {{ weather_numeric('grid_elevation_m', 7, 1) }} as grid_elevation_m,
    loaded_at
from {{ source('eco_raw_data', 'almaty_weather_openmeteo_hourly') }}
where
    weather_time is not null
    and model is not null
