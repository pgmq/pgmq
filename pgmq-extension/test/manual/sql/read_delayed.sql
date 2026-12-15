-- Run with psql -X -v ON_ERROR_STOP=1 -f read_delayed.sql in a test database
-- with pgmq installed. Compare the same workload before and after upgrading.
BEGIN;
SELECT pgmq.create('bench_read_delayed');

-- Put the oldest visible messages at the highest IDs to exercise both
-- visibility filtering and selection in msg_id order.
INSERT INTO pgmq.q_bench_read_delayed (vt, message)
SELECT now() + interval '1 day' + i * interval '1 second',
       jsonb_build_object('id', i)
FROM generate_series(1, 260000) AS i;

DO $$
DECLARE
    due int;
    ids bigint[];
    expected bigint[];
    started timestamptz;
    samples double precision[];
    median_ms double precision;
BEGIN
    FOREACH due IN ARRAY ARRAY[0, 1, 1000, 260000] LOOP
        UPDATE pgmq.q_bench_read_delayed
        SET vt = now() - msg_id * interval '1 second'
        WHERE msg_id > 260000 - due;
        ANALYZE pgmq.q_bench_read_delayed;

        SELECT array_agg(i::bigint ORDER BY i) INTO expected
        FROM generate_series(260001 - due, least(260008 - due, 260000)) AS i;
        samples := '{}';
        FOR trial IN 1..21 LOOP
            started := clock_timestamp();
            SELECT array_agg(msg_id ORDER BY msg_id) INTO ids
            FROM pgmq.read('bench_read_delayed', 60, 8);
            IF trial > 1 THEN
                samples := array_append(samples, 1000::double precision * extract(epoch FROM clock_timestamp() - started));
            END IF;
            IF ids IS DISTINCT FROM expected THEN
                RAISE EXCEPTION 'Expected %, got %', expected, ids;
            END IF;
            -- Make the same batch eligible for the next read.
            UPDATE pgmq.q_bench_read_delayed
            SET vt = now() - msg_id * interval '1 second'
            WHERE msg_id = ANY(ids);
        END LOOP;

        SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY ms) INTO median_ms
        FROM unnest(samples) AS ms;
        RAISE NOTICE '% due, median % ms', due, round(median_ms::numeric, 3);
    END LOOP;
END;
$$;
ROLLBACK;
