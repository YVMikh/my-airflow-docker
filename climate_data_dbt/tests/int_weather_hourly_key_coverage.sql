{% set primary_model = var('primary_weather_model', 'ecmwf_ifs') %}

with expected as (
    select measured_at
    from {{ ref('stg_weather_openmeteo') }}
    where model = '{{ primary_model }}'
),

actual as (
    select measured_at
    from {{ ref('int_weather_hourly') }}
),

missing_keys as (
    select distinct e.measured_at
    from expected as e
    where not exists (
        select 1
        from actual as a
        where a.measured_at = e.measured_at
    )
),

extra_keys as (
    select distinct a.measured_at
    from actual as a
    where not exists (
        select 1
        from expected as e
        where e.measured_at = a.measured_at
    )
)

select
    'missing_in_int' as issue,
    measured_at
from missing_keys

union all

select
    'extra_in_int' as issue,
    measured_at
from extra_keys
