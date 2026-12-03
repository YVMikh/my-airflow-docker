-- Export METAR raw data from PostgreSQL for BigQuery.
-- Validation period: October 2026 (UTC).
-- Include a 30-minute boundary on both sides for hourly alignment.
-- Column order must match almaty_weather_metar_obs.json.
-- Preserve UTC timestamps with microsecond precision.

select
    station,
    to_char(
        valid,
        'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'
    ) as valid,
    tmpf,
    dwpf,
    relh,
    drct,
    sknt,
    p01i,
    alti,
    mslp,
    vsby,
    gust,
    skyl1,
    skyl2,
    skyl3,
    skyl4,
    lon,
    lat,
    elevation,
    skyc1,
    skyc2,
    skyc3,
    skyc4,
    wxcodes,
    metar,
    load_run_id,
    to_char(
        loaded_at at time zone 'UTC',
        'YYYY-MM-DD"T"HH24:MI:SS.US"Z"'
    ) as loaded_at
from public.almaty_weather_metar_obs
where valid >= timestamp '2026-09-30 23:30:00'
    and valid <= timestamp '2026-11-01 00:30:00'
order by valid, station;