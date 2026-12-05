\set ON_ERROR_STOP on

BEGIN READ ONLY;

SET LOCAL TIME ZONE 'UTC';

DO $verify$
DECLARE
    cutoff CONSTANT timestamptz :=
        '2026-11-07 00:00:00+00';

    metric text;
    tbl text;
    diff_count bigint;

BEGIN
    IF current_database() <> 'postgres_almaty_eco_restore_test' THEN
        RAISE EXCEPTION 'Unexpected database: %', current_database();
    END IF;

    FOREACH metric IN ARRAY ARRAY[
        'co', 'no', 'no2', 'o3', 'pm10', 'pm25', 'so2'
    ]
    LOOP
        tbl := 'almaty_' || metric || '_history';

        EXECUTE format(
            'SELECT COUNT(*)
             FROM (
                 SELECT *
                 FROM public.%1$I
                 WHERE datetime_utc >= $1
             ) AS p
             FULL JOIN recovery_dq05.%1$I AS s
                 USING (datetime_utc, station_id)
             WHERE ROW(p.*) IS DISTINCT FROM ROW(s.*)',
            tbl
        ) INTO diff_count USING cutoff;

        IF diff_count <> 0 THEN
            RAISE EXCEPTION '%: differences=%',
                metric, diff_count;
        END IF;

        RAISE NOTICE '%: differences=%, PASS',
            metric, diff_count;

    END LOOP;

    -- TSP: compare complete key sets
    SELECT COUNT(*)
    INTO diff_count
    FROM public.almaty_tsp_history AS p
    FULL JOIN recovery_dq05.almaty_tsp_history AS s
        USING (datetime_utc, station_id)
    WHERE p.datetime_utc IS NULL
       OR s.datetime_utc IS NULL;

    IF diff_count <> 0 THEN
        RAISE EXCEPTION 'TSP: key differences=%', diff_count;
    END IF;

    RAISE NOTICE 'tsp: key differences=%, PASS', diff_count;

    RAISE NOTICE 'DQ-05: recovery verification passed';

END;
$verify$;

ROLLBACK;
