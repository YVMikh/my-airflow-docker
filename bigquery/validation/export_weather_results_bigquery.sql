-- Export transformed weather data from BigQuery
-- for cross-database validation.
-- Validation period: October 2026 (UTC).
-- Exclude the additional boundary hour used for flux alignment.

select *
from `almaty-climate-analytics.analytics_intermediate.int_weather_hourly`
where measured_at >= timestamp '2026-10-01 00:00:00'
    and measured_at < timestamp '2026-11-01 00:00:00'
order by measured_at;