\set ON_ERROR_STOP on

BEGIN READ ONLY;

SET LOCAL TIME ZONE 'UTC';
SET LOCAL DateStyle = 'ISO, YMD';
SET LOCAL extra_float_digits = 3;

SELECT format(
    $query$
    SELECT
        %L AS metric,
        date_trunc('month', datetime_utc)::date AS month,
        COUNT(*) AS row_count,
        md5(
            string_agg(
                md5(p::text),
                '' ORDER BY datetime_utc, station_id COLLATE "C"
            )
        ) AS data_hash
    FROM public.%I AS p
    WHERE %s
    GROUP BY 2
    ORDER BY 2
    $query$,
    metric,
    'almaty_' || metric || '_history',
    CASE
        WHEN metric = 'h2s' THEN
            'TRUE'
        WHEN metric = 'tsp' THEN
            'datetime_utc < TIMESTAMPTZ ''2026-11-05 00:00:00+00'''
        ELSE
            'datetime_utc < TIMESTAMPTZ ''2026-11-07 00:00:00+00'''
    END
)
FROM unnest(ARRAY[
    'co', 'h2s', 'no', 'no2', 'o3',
    'pm10', 'pm25', 'so2', 'tsp'
]) AS m(metric)
ORDER BY metric
\gexec

ROLLBACK;
