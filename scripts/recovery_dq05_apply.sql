\set ON_ERROR_STOP on

BEGIN;

SET LOCAL TIME ZONE 'UTC';
SET LOCAL lock_timeout = '10s';

DO $repair$
DECLARE
    cutoff CONSTANT timestamptz :=
        '2026-11-07 00:00:00+00';

    cols CONSTANT text :=
        'datetime_utc, station_id, station_name, source,
         lat, lon, value_ugm3, raw_value, raw_unit,
         conversion_note, cluster_id, cluster_name,
         load_run_id, loaded_at';

    r record;
    tbl text;
    n bigint;
    deleted_rows bigint;
    inserted_rows bigint;
    max_dt timestamp;
    old_watermark timestamp;
    has_diff boolean;

BEGIN
    -- 1. Database safety guard
    IF current_database() <> 'postgres_almaty_eco_restore_test' THEN
        RAISE EXCEPTION 'Unexpected database: %', current_database();
    END IF;

    -- 2. Lock tables against concurrent writes
    FOR r IN
        SELECT unnest(ARRAY[
            'co', 'no', 'no2', 'o3',
            'pm10', 'pm25', 'so2', 'tsp'
        ]) AS metric
    LOOP
        tbl := 'almaty_' || r.metric || '_history';

        EXECUTE format(
            'LOCK TABLE public.%I, recovery_dq05.%I
             IN SHARE ROW EXCLUSIVE MODE',
            tbl, tbl
        );
    END LOOP;

    LOCK TABLE monitoring.etl_watermarks
        IN SHARE ROW EXCLUSIVE MODE;

    -- 3. Expected counts and watermark values
    FOR r IN
        SELECT *
        FROM (VALUES
            ('co',   376230, 3288,  3357,
             '2026-12-03 20:00', '2026-12-04 20:00'),
            ('no',   348565, 1156,  1172,
             '2026-12-03 20:00', '2026-12-04 20:00'),
            ('no2',  370407, 1080,  1190,
             '2026-11-29 20:00', '2026-12-04 20:00'),
            ('o3',     1630,  188,   192,
             '2026-11-26 13:00', '2026-11-26 13:00'),
            ('pm10', 367849, 1487,  1439,
             '2026-11-29 20:00', '2026-12-04 20:00'),
            ('pm25', 783899, 78484, 94846,
             '2026-11-29 21:00', '2026-12-04 21:00'),
            ('so2',  303726, 1900,  1928,
             '2026-12-03 20:00', '2026-12-04 20:00'),
            ('tsp',   43406,  172, 43234,
             '2026-11-13 11:00', '2025-12-20 12:00')
        ) AS v(
            metric, raw_count, delete_count, recovery_count,
            old_wm, new_wm
        )
    LOOP
        tbl := 'almaty_' || r.metric || '_history';

        deleted_rows := 0;
        inserted_rows := 0;

        -- 4. Validate initial RAW count
        EXECUTE format(
            'SELECT COUNT(*) FROM public.%I', tbl
        ) INTO n;

        IF n <> r.raw_count THEN
            RAISE EXCEPTION '%: unexpected RAW count %',
                r.metric, n;
        END IF;

        -- 5. Validate recovery count and maximum timestamp
        EXECUTE format(
            'SELECT COUNT(*), timezone(''UTC'', MAX(datetime_utc))
             FROM recovery_dq05.%I', tbl
        ) INTO n, max_dt;

        IF n <> r.recovery_count
           OR max_dt IS DISTINCT FROM r.new_wm::timestamp THEN
            RAISE EXCEPTION '%: unexpected recovery data',
                r.metric;
        END IF;

        -- 6. Validate current watermark
        SELECT last_successful_loaded_at
        INTO STRICT old_watermark
        FROM monitoring.etl_watermarks
        WHERE source_name = r.metric;

        IF old_watermark IS DISTINCT FROM r.old_wm::timestamp THEN
            RAISE EXCEPTION '%: unexpected old watermark %',
                r.metric, old_watermark;
        END IF;

        IF r.metric <> 'tsp' THEN

            -- 7. Validate recovery period
            EXECUTE format(
                'SELECT COUNT(*) FROM recovery_dq05.%I
                 WHERE datetime_utc < $1', tbl
            ) INTO n USING cutoff;

            IF n <> 0 THEN
                RAISE EXCEPTION '%: recovery before cutoff',
                    r.metric;
            END IF;

            -- 8. Replace affected period
            EXECUTE format(
                'DELETE FROM public.%I
                 WHERE datetime_utc >= $1', tbl
            ) USING cutoff;

            GET DIAGNOSTICS deleted_rows = ROW_COUNT;

            IF deleted_rows <> r.delete_count THEN
                RAISE EXCEPTION '%: unexpected deleted count %',
                    r.metric, deleted_rows;
            END IF;

            EXECUTE format(
                'INSERT INTO public.%I (%s)
                 SELECT %s FROM recovery_dq05.%I',
                tbl, cols, cols, tbl
            );

            GET DIAGNOSTICS inserted_rows = ROW_COUNT;

            IF inserted_rows <> r.recovery_count THEN
                RAISE EXCEPTION '%: unexpected inserted count %',
                    r.metric, inserted_rows;
            END IF;

            -- 9. Verify exact equality with recovery data
            EXECUTE format(
                'SELECT EXISTS (
                    SELECT %s FROM recovery_dq05.%I
                    EXCEPT ALL
                    SELECT %s FROM public.%I
                    WHERE datetime_utc >= $1
                )',
                cols, tbl, cols, tbl
            ) INTO has_diff USING cutoff;

            IF has_diff THEN
                RAISE EXCEPTION '%: recovery comparison failed',
                    r.metric;
            END IF;

        ELSE

            -- 10. TSP: verify that no valid keys are missing
            SELECT EXISTS (
                SELECT datetime_utc, station_id
                FROM recovery_dq05.almaty_tsp_history
                EXCEPT
                SELECT datetime_utc, station_id
                FROM public.almaty_tsp_history
            ) INTO has_diff;

            IF has_diff THEN
                RAISE EXCEPTION 'TSP: missing valid keys';
            END IF;

            -- Verify that all extra keys belong to the
            -- previously identified station and period
            SELECT COUNT(*)
            INTO n
            FROM public.almaty_tsp_history AS p
            WHERE NOT EXISTS (
                SELECT 1
                FROM recovery_dq05.almaty_tsp_history AS s
                WHERE s.datetime_utc = p.datetime_utc
                  AND s.station_id = p.station_id
            )
            AND (
                p.station_id IS DISTINCT FROM 'kgmt_58'
                OR p.datetime_utc < '2026-11-05 00:00:00+00'
                OR p.datetime_utc >= '2026-11-14 00:00:00+00'
            );

            IF n <> 0 THEN
                RAISE EXCEPTION 'TSP: unexpected extra keys';
            END IF;

            -- Remove only keys absent from current archive
            DELETE FROM public.almaty_tsp_history AS p
            WHERE NOT EXISTS (
                SELECT 1
                FROM recovery_dq05.almaty_tsp_history AS s
                WHERE s.datetime_utc = p.datetime_utc
                  AND s.station_id = p.station_id
            );

            GET DIAGNOSTICS deleted_rows = ROW_COUNT;

            IF deleted_rows <> r.delete_count THEN
                RAISE EXCEPTION 'TSP: unexpected deleted count %',
                    deleted_rows;
            END IF;

        END IF;

        -- 11. Verify final RAW count and maximum timestamp
        EXECUTE format(
            'SELECT COUNT(*), timezone(''UTC'', MAX(datetime_utc))
             FROM public.%I', tbl
        ) INTO n, max_dt;

        IF n <> r.raw_count - deleted_rows + inserted_rows
           OR max_dt IS DISTINCT FROM r.new_wm::timestamp THEN
            RAISE EXCEPTION '%: final RAW validation failed',
                r.metric;
        END IF;

        -- 12. Synchronize watermark and reset ETag
        UPDATE monitoring.etl_watermarks
        SET last_successful_loaded_at = max_dt,
            source_etag = NULL,
            updated_at = now()
        WHERE source_name = r.metric;

        GET DIAGNOSTICS n = ROW_COUNT;

        IF n <> 1 THEN
            RAISE EXCEPTION '%: watermark update failed',
                r.metric;
        END IF;

        RAISE NOTICE '%: deleted=%, inserted=%, watermark=%',
            r.metric, deleted_rows, inserted_rows, max_dt;

    END LOOP;

    RAISE NOTICE 'DQ-05: all transaction checks passed';

END;
$repair$;

ROLLBACK;
