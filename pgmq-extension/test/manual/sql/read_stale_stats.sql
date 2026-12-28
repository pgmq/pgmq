-- Run in a disposable database with pgmq installed. VACUUM needs autocommit.
-- psql -X -v percent=10 -v layout=first -f read_stale_stats.sql
-- Repeat for 0, 10, 50 and 100 percent on each revision. With auto_explain
-- available, pass -v plans=1 to log the actual nested claim after timing.
\set ON_ERROR_STOP on
\if :{?percent}
\else
  \set percent 10
\endif
\if :{?layout}
\else
  \set layout first
\endif

-- Use a new queue for each run so no existing messages are touched.
SELECT 'bench_stale_' || pg_backend_pid() AS q \gset
SELECT 'q_' || :'q' AS tbl \gset
SELECT :'layout' IN ('first', 'last', 'mixed') AND :percent BETWEEN 0 AND 100
       AND to_regclass('pgmq.' || :'tbl') IS NULL AS valid \gset
\if :valid
\else
  DO $$ BEGIN RAISE EXCEPTION 'Invalid parameters or queue already exists'; END $$;
\endif
SELECT pgmq.create(:'q');
ALTER TABLE pgmq.:"tbl" SET (autovacuum_enabled = false);
INSERT INTO pgmq.:"tbl" (vt, message)
SELECT now() + interval '1 day', '{}'::jsonb FROM generate_series(1, 1000000);
VACUUM ANALYZE pgmq.:"tbl";

-- Spread mixed IDs deterministically using a multiplier coprime to 1000000.
UPDATE pgmq.:"tbl" SET vt = now() - interval '1 minute'
WHERE CASE :'layout'
    WHEN 'first' THEN msg_id - 1
    WHEN 'last' THEN 1000000 - msg_id
    WHEN 'mixed' THEN (msg_id * 618033) % 1000000
END < :percent * 10000;
VACUUM pgmq.:"tbl";

SELECT coalesce(array_agg(msg_id ORDER BY msg_id), '{}') AS expected
FROM (SELECT msg_id FROM pgmq.:"tbl" WHERE vt <= now() ORDER BY msg_id LIMIT 8) s \gset

-- Roll back each claim so every trial sees the same messages.
CREATE OR REPLACE FUNCTION pg_temp.time_read(q text, expected bigint[])
RETURNS SETOF double precision LANGUAGE plpgsql AS $$
DECLARE
    started timestamptz;
    elapsed_ms double precision;
    ids bigint[];
BEGIN
    FOR trial IN 1..22 LOOP
        BEGIN
            started := clock_timestamp();
            SELECT coalesce(array_agg(msg_id ORDER BY msg_id), '{}') INTO ids
            FROM pgmq.read(q, 30, 8);
            elapsed_ms := extract(epoch FROM clock_timestamp() - started) * 1000;
            IF ids IS DISTINCT FROM expected THEN
                RAISE EXCEPTION 'Expected %, got %', expected, ids;
            END IF;
            RAISE SQLSTATE 'P6090';
        EXCEPTION WHEN SQLSTATE 'P6090' THEN
            IF trial > 2 THEN
                RETURN NEXT elapsed_ms;
            END IF;
        END;
    END LOOP;
END;
$$;

SELECT :'layout' AS layout, :percent AS visible_percent,
       percentile_cont(0.5) WITHIN GROUP (ORDER BY ms) AS median_ms,
       percentile_disc(0.95) WITHIN GROUP (ORDER BY ms) AS p95_ms
FROM pg_temp.time_read(:'q', :'expected') AS ms;

\if :{?plans}
BEGIN;
LOAD 'auto_explain';
SET LOCAL client_min_messages = log;
SET LOCAL auto_explain.log_nested_statements = on;
SET LOCAL auto_explain.log_analyze = on;
SET LOCAL auto_explain.log_buffers = on;
SET LOCAL auto_explain.log_timing = off;
SET LOCAL auto_explain.log_min_duration = 0;
SELECT msg_id FROM pgmq.read(:'q', 30, 8);
ROLLBACK;
\endif
SELECT pgmq.drop_queue(:'q');
